#!/usr/bin/env python3
"""dlt-sync against real dlt and a real Publisher.

The dlt checks need only dlt and pyarrow at their pins. The end-to-end flow also needs a Publisher whose admin
API is at DLT_SYNC_ADMIN, started with the shipped assets/publisher.config.json (REST at DLT_SYNC_REST, default
http://127.0.0.1:4000), and it uses the default catalog, so it drops, and clears the staging of, the syncs `shop`, `widen` and `keyless`.

    DLT_SYNC_ADMIN=http://127.0.0.1:4050/api/v0 uv run --with dlt==1.33.0 --with pyarrow==26.0.1 \\
        python -m unittest dlt_sync_e2e_test
"""
import contextlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import dlt_sync
from dlt_sync_test import FakeAdmin

try:
    import dlt
    import pyarrow

    # Another version runs the 1.33.0-specific assertions and fails them, so it skips instead.
    DLT_AT_PINS = {"dlt": dlt.__version__, "pyarrow": pyarrow.__version__} == dlt_sync.PINS
except ImportError:
    DLT_AT_PINS = False

ADMIN = os.environ.get("DLT_SYNC_ADMIN")
REST = os.environ.get("DLT_SYNC_REST", "http://127.0.0.1:4000").rstrip("/")
SCRIPTS = Path(__file__).resolve().parent
EXAMPLE = SCRIPTS.parent / "assets" / "example_source.py"
UTC = timezone.utc
BASE = datetime(2025, 1, 1, tzinfo=UTC)
CATALOG = "dlt_sync"
SYNCS = ("shop", "widen", "keyless")

WIDEN_SOURCE = '''
import os
from datetime import datetime, timedelta, timezone
import dlt
import pyarrow as pa

BASE = datetime(2025, 1, 1, tzinfo=timezone.utc)

@dlt.source(name="widen")
def widen():
    @dlt.resource(name="facts", write_disposition="merge", primary_key="id")
    def facts(updated_at=dlt.sources.incremental("updated_at", initial_value=BASE)):
        qty = pa.int32() if os.environ["QTY_BITS"] == "32" else pa.int64()
        yield pa.table({
            "id": pa.array(range(5), pa.int64()),
            "qty": pa.array(range(5), qty),
            "updated_at": pa.array([BASE + timedelta(hours=i) for i in range(5)], pa.timestamp("us", tz="UTC")),
        })
    return facts
'''

KEYLESS_SOURCE = '''
import os
import dlt

@dlt.source(name="keyless")
def keyless():
    @dlt.resource(name="tags", write_disposition="replace")
    def tags():
        edit = int(os.environ.get("EDIT", "0"))
        for i in range(int(os.environ.get("COUNT", "120"))):
            yield {"name": f"tag_{i}", "weight": i + edit}
    return tags
'''


def utc_rows(count):
    return [{"id": i, "updated_at": BASE + timedelta(hours=i), "meta": {"a": i}} for i in range(count)]


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
class DltBehaviorTests(unittest.TestCase):
    """What dlt 1.33.0 does that dlt-sync leans on."""

    def setUp(self):
        import dlt

        self.dlt = dlt
        self.work = Path(tempfile.mkdtemp(prefix="dlt-sync-test-"))
        self.addCleanup(os.environ.update, dict(os.environ))  # load_source and main() set DLT_PROJECT_DIR and sys.path
        self.addCleanup(self.restore_environ, set(os.environ))
        self.addCleanup(setattr, sys, "path", list(sys.path))
        os.environ.update(dlt_sync.DLT_ENV)
        os.environ["DLT_DATA_DIR"] = str(self.work / "dlt-data")
        self.addCleanup(shutil.rmtree, self.work, True)

    @staticmethod
    def restore_environ(keep):
        for name in set(os.environ) - keep:
            del os.environ[name]

    def arg_declared(self, rows=None):
        dlt = self.dlt
        data = rows if rows is not None else utc_rows(10)

        @dlt.resource(name="argres", write_disposition="merge", primary_key="id")
        def argres(updated_at=dlt.sources.incremental("updated_at", initial_value=BASE)):
            yield from data

        return argres

    def hint_declared(self):
        dlt = self.dlt

        @dlt.resource(name="declres", write_disposition="merge", primary_key="id")
        def declres():
            yield from utc_rows(10)

        declres.apply_hints(incremental=dlt.sources.incremental("updated_at", initial_value=BASE + timedelta(hours=1)))
        return declres

    def stage(self, resource, start, end, name="staged"):
        facts = dlt_sync.introspect(resource)
        dlt_sync.apply_window(resource, facts.cursor_path, start, end)
        files, _ = dlt_sync.extract_stream(resource, resource.name, self.work / name, self.work / name)
        return files

    def test_the_window_overrides_an_argument_and_a_resource_declared_incremental(self):
        for resource in (self.arg_declared(), self.hint_declared()):
            files = self.stage(resource, BASE + timedelta(hours=3), BASE + timedelta(hours=6), resource.name)
            self.assertEqual(sum(f.rows for f in files), 3, resource.name)  # half-open: hours 3, 4 and 5

    def test_a_row_with_a_null_cursor_is_staged_as_credible_loads_it(self):
        dlt = self.dlt

        @dlt.resource(name="nullres", write_disposition="merge", primary_key="id")
        def nullres(updated_at=dlt.sources.incremental("updated_at", initial_value=BASE)):
            yield from [*utc_rows(2), {"id": 99, "updated_at": None}]

        files = self.stage(nullres, BASE, BASE + timedelta(hours=6))
        self.assertEqual(sum(f.rows for f in files), 3)

    def test_the_bare_extract_reads_no_dlt_state_between_runs(self):
        resource = self.arg_declared()
        self.stage(resource, BASE + timedelta(hours=3), BASE + timedelta(hours=6), "first")
        files = self.stage(resource, BASE + timedelta(hours=2), BASE + timedelta(hours=5), "second")
        self.assertEqual(sum(f.rows for f in files), 3)

    def test_introspection_runs_none_of_the_authors_code(self):
        calls = []
        dlt = self.dlt

        @dlt.resource(name="argres", write_disposition="merge", primary_key="id")
        def argres(updated_at=dlt.sources.incremental("updated_at", initial_value=BASE)):
            calls.append("body")
            yield from utc_rows(2)

        facts = dlt_sync.introspect(argres)
        self.assertEqual((facts.cursor_path, facts.initial_value, calls), ("updated_at", BASE, []))
        self.assertEqual(dlt_sync.spec_from_hints(facts.table, dlt_sync.snake_case(), True).cursor, "updated_at")

    def test_a_text_cursor_is_refused_with_the_add_map_fix(self):
        dlt = self.dlt

        @dlt.resource(name="textcur", write_disposition="merge", primary_key="id")
        def textcur(updated_at=dlt.sources.incremental("updated_at", initial_value=BASE)):
            yield {"id": 1, "updated_at": "2026-01-01T03:00:00Z"}

        with self.assertRaises(dlt_sync.Refusal) as refused:
            self.stage(textcur, BASE, BASE + timedelta(days=1))
        self.assertIn("add_map", refused.exception.fix)

    def test_an_add_map_that_makes_the_cursor_a_datetime_is_accepted(self):
        dlt = self.dlt

        @dlt.resource(name="textcur", write_disposition="merge", primary_key="id")
        def textcur(updated_at=dlt.sources.incremental("updated_at", initial_value=BASE)):
            yield {"id": 1, "updated_at": "2026-01-01T03:00:00+00:00"}

        textcur.add_map(lambda row: {**row, "updated_at": datetime.fromisoformat(row["updated_at"])})
        files = self.stage(textcur, BASE, BASE + timedelta(days=700))
        self.assertEqual(files[0].columns["updated_at"], "timestamp[us, tz=UTC]")

    def test_a_columns_decimal_hint_is_ignored_as_it_is_in_credibles_runner_and_is_reported(self):
        dlt = self.dlt

        @dlt.resource(
            name="dec", write_disposition="merge", primary_key="id", columns={"amt": {"data_type": "decimal", "precision": 10, "scale": 2}}
        )
        def dec(updated_at=dlt.sources.incremental("updated_at", initial_value=BASE)):
            from decimal import Decimal

            yield {"id": 1, "amt": Decimal("1.50"), "updated_at": BASE}

        facts = dlt_sync.introspect(dec)
        self.assertEqual(dlt_sync.declared_type_hints(facts.table), ["amt"])
        files = self.stage(dec, BASE, BASE + timedelta(days=1))
        self.assertEqual(files[0].columns["amt"], "decimal128(38, 9)")

    def test_staged_files_drop_dlts_columns_and_type_nested_values_json(self):
        files = self.stage(self.arg_declared(), BASE, BASE + timedelta(days=1))
        self.assertEqual(list(files[0].columns), ["id", "updated_at", "meta"])
        self.assertEqual(files[0].columns["meta"], "json")

    def test_a_field_that_changes_type_within_a_run_is_refused_but_a_numeric_string_is_coerced(self):
        dlt = self.dlt

        @dlt.resource(name="var", write_disposition="append")
        def variant():
            yield [{"id": 1}, {"id": "ten"}]

        @dlt.resource(name="coerced", write_disposition="append")
        def coerced():
            yield [{"id": 1}, {"id": "12"}]

        with self.assertRaises(dlt_sync.Refusal) as refused:
            dlt_sync.extract_stream(variant, "var", self.work / "v", self.work)
        self.assertIn("changed type within this run", str(refused.exception))
        files, _ = dlt_sync.extract_stream(coerced, "coerced", self.work / "c", self.work)
        self.assertEqual((files[0].rows, files[0].columns["id"]), (2, "int64"))

    def arrow_resource(self, **columns):
        dlt = self.dlt
        import pyarrow as pa

        @dlt.resource(name="docs", write_disposition="merge", primary_key="id")
        def docs(updated_at=dlt.sources.incremental("updated_at", initial_value=BASE)):
            yield pa.table(
                {
                    "id": pa.array(range(3), pa.int64()),
                    "updated_at": pa.array([BASE + timedelta(hours=i) for i in range(3)], pa.timestamp("us", tz="UTC")),
                    **columns,
                }
            )

        return docs

    def staged_text(self, name, **columns):
        import pyarrow.parquet as pq

        files = self.stage(self.arrow_resource(**columns), BASE, BASE + timedelta(days=1), name)
        table = pq.read_table(files[0].path)
        return files[0].columns, {column: table[column].to_pylist() for column in columns}

    def test_arrow_struct_list_and_map_columns_are_staged_as_json_text_like_credibles_runner(self):
        import pyarrow as pa

        kinds, text = self.staged_text(
            "nested",
            meta=pa.array([{"a": i} for i in range(3)]),
            tags=pa.array([[i, i + 1] for i in range(3)]),
            attrs=pa.array([[("k", i)] for i in range(3)], pa.map_(pa.string(), pa.int64())),
        )
        self.assertEqual([kinds[c] for c in ("meta", "tags", "attrs")], ["json", "json", "json"])
        self.assertEqual((text["meta"][0], text["tags"][1], text["attrs"][2]), ('{"a":0}', "[1,2]", '{"k":2}'))

    def test_nested_json_text_follows_the_runners_fallbacks(self):
        import pyarrow as pa

        _, text = self.staged_text(
            "fallbacks",
            nan=pa.array([{"x": float("nan")}, None, {"x": 1.5}]),
            blob=pa.array([{"b": b"\x01\x02"}, None, None]),
            keys=pa.array([[(1, "v")], None, []], pa.map_(pa.int64(), pa.string())),
            accent=pa.array([{"s": "é"}, None, None]),
        )
        self.assertEqual(text["nan"], ['{"x":null}', None, '{"x":1.5}'])
        self.assertEqual(text["blob"][0], '{"b":"AQI="}')
        self.assertEqual(text["keys"], ['{"1":"v"}', None, "{}"])
        self.assertEqual(text["accent"][0], '{"s":"é"}')

    def test_a_dictionary_column_is_staged_as_its_plain_values_even_inside_a_struct(self):
        import pyarrow as pa

        words = pa.array(["a", "b", "a"]).dictionary_encode()
        box = pa.StructArray.from_arrays([words], names=["w"])
        kinds, text = self.staged_text("dictionary", word=words, box=box)
        self.assertEqual(kinds["word"], "string")
        self.assertEqual(text["word"], ["a", "b", "a"])
        self.assertEqual(text["box"], ['{"w":"a"}', '{"w":"b"}', '{"w":"a"}'])

    def rotating(self, count=2):
        import pyarrow as pa

        dlt = self.dlt
        os.environ["DATA_WRITER__FILE_MAX_ITEMS"] = "1"
        self.addCleanup(os.environ.pop, "DATA_WRITER__FILE_MAX_ITEMS", None)

        @dlt.resource(name="rot", write_disposition="append")
        def rot():
            for i in range(count):
                yield pa.table({"n": pa.array([i], pa.int64())})

        return rot

    def patch_rewrite(self, replacement):
        real = dlt_sync.rewrite_file
        dlt_sync.rewrite_file = replacement(real)
        self.addCleanup(setattr, dlt_sync, "rewrite_file", real)

    def refuse_second_file(self):
        calls = []

        def refuse(real):
            def rewrite(path, json_columns, target):
                calls.append(target)
                if len(calls) == 2:
                    raise dlt_sync.Refusal("a bad file", "fix it")
                return real(path, json_columns, target)

            return rewrite

        self.patch_rewrite(refuse)

    def test_a_refused_file_fails_the_stream_and_leaves_no_staged_files(self):
        self.refuse_second_file()
        with self.assertRaises(dlt_sync.Refusal) as refused:
            dlt_sync.extract_stream(self.rotating(), "rot", self.work / "refused", self.work)
        self.assertIn("a bad file", str(refused.exception))
        self.assertEqual(list((self.work / "refused").glob("*.parquet")), [])

    def test_a_failed_job_that_does_not_raise_still_fails_the_stream(self):
        os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "false"
        self.refuse_second_file()
        with self.assertRaises(dlt_sync.Refusal):
            dlt_sync.extract_stream(self.rotating(), "rot", self.work / "quiet", self.work)
        self.assertEqual(list((self.work / "quiet").glob("*.parquet")), [])

    def test_a_failed_job_that_does_not_raise_says_why_it_failed(self):
        os.environ["LOAD__RAISE_ON_FAILED_JOBS"] = "false"
        from dlt.common.destination.exceptions import DestinationTerminalException

        def fail_second(real):
            calls = []

            def rewrite(path, json_columns, target):
                calls.append(target)
                if len(calls) == 2:
                    raise DestinationTerminalException("OSError: no space left on device " + "x" * 400)
                return real(path, json_columns, target)

            return rewrite

        self.patch_rewrite(fail_second)
        with self.assertRaises(dlt_sync.Refusal) as refused:
            dlt_sync.extract_stream(self.rotating(), "rot", self.work / "why", self.work)
        message = str(refused.exception)
        self.assertIn("no space left on device", message)
        self.assertLess(len(message), 450)

    def test_arrow_column_names_that_snake_case_changes_are_reported(self):
        import pyarrow as pa

        dlt = self.dlt

        @dlt.resource(name="renamed", write_disposition="append")
        def renamed():
            yield pa.table({"Order Id": pa.array([1], pa.int64())})

        files, seen = dlt_sync.extract_stream(renamed, "renamed", self.work / "renamed", self.work)
        self.assertEqual(dlt_sync.renamed_fields(seen, dlt_sync.snake_case()), {"Order Id": "order_id"})
        self.assertEqual(list(files[0].columns), ["order_id"])

    def test_an_arrow_json_column_is_staged_as_json(self):
        import pyarrow as pa

        storage = pa.array(['{"a": 1}', '{"a": 2}', None])
        docs = self.arrow_resource(doc=pa.ExtensionArray.from_storage(pa.json_(), storage))
        files = self.stage(docs, BASE, BASE + timedelta(days=1), "arrowjson")
        self.assertEqual((files[0].rows, files[0].columns["doc"]), (3, "json"))

    def test_an_int_cursor_with_no_initial_value_is_unix_seconds_and_a_datetime_window_is_refused_with_that_fix(self):
        dlt = self.dlt

        @dlt.resource(name="events", write_disposition="merge", primary_key="id")
        def events(ts=dlt.sources.incremental("ts")):
            yield [{"id": i, "ts": 1767225600 + i * 3600} for i in range(5)]

        facts = dlt_sync.introspect(events)
        absent = "the table does not exist yet"
        window = dlt_sync.resolve_window(None, None, None, "ts", absent, datetime.now(UTC), facts.initial_value)
        with self.assertRaises(dlt_sync.Refusal) as refused:
            self.stage(events, window.start, window.end, "datetime")
        self.assertIn("unix seconds", refused.exception.fix)
        self.assertNotIn("add_map", refused.exception.fix)
        window = dlt_sync.resolve_window("1767229200", "1767240000", None, "ts", absent, datetime.now(UTC), facts.initial_value)
        files = self.stage(events, dlt_sync.coerce_bound(window.start, window.kind), dlt_sync.coerce_bound(window.end, window.kind), "digits")
        self.assertEqual(sum(f.rows for f in files), 3)  # half-open: the hours at 1767229200, 1767232800 and 1767236400

    def test_a_transformer_and_a_dynamic_table_name_are_refused(self):
        dlt = self.dlt

        @dlt.resource(name="base")
        def base():
            yield {"id": 1}

        @dlt.transformer(data_from=base, name="tr")
        def tr(item):
            yield item

        @dlt.resource(name="dyn", table_name=lambda item: "t" + str(item["id"]))
        def dyn():
            yield {"id": 1}

        for resource in (tr, dyn):
            with self.assertRaises(dlt_sync.Refusal, msg=resource.name):
                dlt_sync.introspect(resource)


    def run_main(self, *args):
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            code = dlt_sync.main(list(args))
        return code, err.getvalue()

    def test_a_bad_bound_is_refused_before_any_server_call_or_extraction(self):
        for streams in ("orders", "products"):  # a replace-only stream takes no bounds, and is still checked
            with FakeAdmin([]) as admin:
                code, err = self.run_main("run", f"{EXAMPLE}:shop", "--streams", streams, "--start", "garbage", "--admin", admin.base)
                self.assertEqual(code, 1)
                self.assertEqual(err.count("is not a bound"), 1, err)
        with FakeAdmin([]) as admin:
            code, err = self.run_main("run", f"{EXAMPLE}:shop", "--start", "1767225600", "--end", "2026-02-01T00:00:00Z", "--admin", admin.base)
            self.assertEqual((code, err.count("different forms")), (1, 1), err)

    def test_two_resources_with_one_table_name_are_refused_naming_both(self):
        source = self.work / "twins.py"
        source.write_text(
            "import dlt\n"
            "@dlt.source(name='twins')\n"
            "def twins():\n"
            "    @dlt.resource(name='orders_a', table_name='orders', write_disposition='replace')\n"
            "    def a():\n"
            "        yield {'id': 1}\n"
            "    @dlt.resource(name='orders_b', table_name='orders', write_disposition='replace')\n"
            "    def b():\n"
            "        yield {'id': 2}\n"
            "    return a, b\n"
        )
        code, err = self.run_main("check", f"{source}:twins")
        self.assertEqual(code, 1)
        self.assertIn("'orders_a' and 'orders_b' are both the stream orders", err)

    def test_a_publisher_refusal_before_anything_is_staged_does_not_say_files_were_kept(self):
        broken = (409, {"code": 409, "message": "boom", "reason": "BOOM"})
        with tempfile.TemporaryDirectory() as lake, FakeAdmin([(200, {"dataPath": lake}), (200, {}), broken, broken]) as admin:
            code, err = self.run_main("run", f"{EXAMPLE}:shop", "--admin", admin.base)
        self.assertEqual((code, err.count("Publisher refused it")), (1, 2), err)
        self.assertNotIn("staged files kept", err)


@unittest.skipUnless(DLT_AT_PINS and ADMIN, "needs dlt and pyarrow at their pins, and DLT_SYNC_ADMIN (a Publisher admin API)")
class EndToEndTests(unittest.TestCase):
    """One lifecycle in order, against the default catalog; each step builds on the one before."""

    widening_reported = True

    @classmethod
    def setUpClass(cls):
        cls.tmp = Path(tempfile.mkdtemp(prefix="dlt-sync-e2e-"))
        example = EXAMPLE.read_text()
        sources = {
            "renamed_cursor.py": example.replace("updated_at", "modified_at"),
            "type_change.py": example.replace('"total": 10.5 + i,', '"total": str(10.5 + i),'),
            "widen.py": WIDEN_SOURCE,
            "keyless.py": KEYLESS_SOURCE,
        }
        for name, text in sources.items():
            (cls.tmp / name).write_text(text)
        cls.package = cls.tmp / "reader"
        cls.package.mkdir()
        (cls.package / "publisher.json").write_text(json.dumps({"name": "e2e_read", "version": "1.0.0"}))
        (cls.package / "m.malloy").write_text("source: orders is lake.table('shop.orders')\n")
        for sync in SYNCS:
            cls.cli("reset", sync)  # also clears the staging an earlier failed run kept

    @classmethod
    def tearDownClass(cls):
        for sync in SYNCS:
            cls.cli("reset", sync)
        shutil.rmtree(cls.tmp, ignore_errors=True)

    @classmethod
    def cli(cls, *args, **env):
        done = subprocess.run(
            [sys.executable, str(SCRIPTS / "dlt_sync.py"), *args, *(["--admin", ADMIN] if args[0] in ("run", "reset") else [])],
            env={**os.environ, **env},  # the real HOME: a temp one left the shared dlt_sync catalog's recorded dataPath at a deleted directory
            capture_output=True,
            text=True,
            cwd=str(cls.tmp),
        )
        return done.returncode, done.stdout, done.stderr

    @staticmethod
    def api(path):
        try:
            with urllib.request.urlopen(f"{ADMIN}/catalogs/{CATALOG}{path}", timeout=30) as response:
                return json.loads(response.read())
        except urllib.error.HTTPError as error:
            with error:
                return {"code": error.code, **json.loads(error.read())}

    @classmethod
    def catalog(cls):
        return cls.api("")

    def table(self, sync, name):
        return self.api(f"/schemas/{sync}/tables/{name}")

    def ok(self, *args, **env):
        code, out, err = self.cli(*args, **env)
        self.assertEqual(code, 0, f"{args}\n{out}\n{err}")
        return out

    def refused(self, *args, **env):
        code, out, err = self.cli(*args, **env)
        self.assertEqual(code, 1, f"{args}\n{out}\n{err}")
        return err

    def test_01_check_needs_no_server_and_writes_nothing(self):
        out = self.ok("check", str(EXAMPLE) + ":shop")
        self.assertIn("rows 10", out)
        self.assertIn("rows 5", out)
        self.assertIn("load body", out)
        self.assertEqual(self.table("shop", "orders").get("code"), 404)

    def test_02_run_creates_the_tables(self):
        out = self.ok("run", str(EXAMPLE) + ":shop")
        type(self).widening_reported = "widening report unavailable" not in out
        self.assertIn("loaded 10 inserted, 0 replaced, 0 unchanged, 0 deleted; rowCount 10", out)
        self.assertIn("loaded 5 inserted", out)
        orders = self.table("shop", "orders")
        self.assertEqual(orders["rowCount"], 10)
        self.assertEqual({c["name"]: c["type"] for c in orders["columns"]}["lines"], "JSON")
        self.assertEqual(sorted(c["name"] for c in orders["columns"]), ["customer", "id", "lines", "status", "total", "updated_at"])
        self.assertEqual(self.table("shop", "products")["rowCount"], 5)
        staging = dlt_sync.staging_dir(self.catalog()["dataPath"], "shop")
        self.assertEqual(list(staging.iterdir()), [], "staged files are deleted after a 2xx")

    def test_03_run_again_starts_an_hour_before_cursor_max_and_changes_nothing(self):
        out = self.ok("run", str(EXAMPLE) + ":shop")
        self.assertIn("window 2025-01-01T08:00:00+00:00", out)
        self.assertEqual(out.count("no change"), 2, out)
        self.assertEqual(self.table("shop", "orders")["rowCount"], 10)

    def test_04_new_rows_are_the_only_ones_that_merge(self):
        out = self.ok("run", str(EXAMPLE) + ":shop", SOURCES__SHOP__ORDER_COUNT="13")
        self.assertIn("loaded 3 inserted, 0 replaced, 2 unchanged, 0 deleted; rowCount 13", out)

    def test_05_malloy_counts_the_table_through_the_serving_api(self):
        base = f"{REST}/api/v0/environments/dlt-sync/packages"

        def send(method, url, body=None):
            request = urllib.request.Request(url, method=method, data=None if body is None else json.dumps(body).encode(), headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(request, timeout=120) as response:
                return json.loads(response.read() or b"null")

        send("POST", base, {"name": "e2e_read", "location": str(self.package)})
        try:
            answer = send("POST", f"{base}/e2e_read/models/m.malloy/query", {"query": "run: orders -> { aggregate: n is count() }", "compactJson": True})
        finally:
            send("DELETE", f"{base}/e2e_read")
        self.assertEqual(json.loads(answer["result"]), [{"n": 13}])

    def test_06_a_renamed_cursor_is_a_full_pull_with_the_reason(self):
        out = self.ok("run", str(self.tmp / "renamed_cursor.py") + ":shop")
        self.assertIn("did not use cursor modified_at", out)
        self.assertIn("window 2000-01-01T00:00:00+00:00", out)
        self.assertIn("rows 10", out)

    def test_07_reset_then_run_is_a_full_pull_into_fresh_tables(self):
        self.ok("reset", "shop")
        out = self.ok("run", str(EXAMPLE) + ":shop")
        self.assertIn("the table does not exist yet", out)
        self.assertIn("loaded 10 inserted, 0 replaced, 0 unchanged, 0 deleted; rowCount 10", out)

    def test_08_a_type_change_is_refused_with_its_fix(self):
        err = self.refused("run", str(self.tmp / "type_change.py") + ":shop")
        self.assertIn("LOAD_COLUMN_MISMATCH", err)
        self.assertIn("`total` is DOUBLE in the table and VARCHAR in this run", err)
        self.assertIn("fix:", err)
        self.assertIn("staged files kept in", err)

    def test_09_an_emptied_replace_under_100_prior_rows_loads_nothing(self):
        out = self.ok("run", str(EXAMPLE) + ":shop", SOURCES__SHOP__PRODUCT_COUNT="0")
        self.assertIn("the extract is empty: nothing loads", out)
        self.assertEqual(self.table("shop", "products")["rowCount"], 5)

    def test_10_an_emptied_replace_over_100_prior_rows_is_a_row_drop(self):
        self.ok("run", str(EXAMPLE) + ":shop", SOURCES__SHOP__PRODUCT_COUNT="150")
        self.assertEqual(self.table("shop", "products")["rowCount"], 150)
        err = self.refused("run", str(EXAMPLE) + ":shop", SOURCES__SHOP__PRODUCT_COUNT="0")
        self.assertIn("ROW_DROP_GUARD", err)
        self.assertNotIn("staged files kept", err)  # the empty extract staged nothing
        self.assertEqual(self.table("shop", "products")["rowCount"], 150)

    def test_11_a_widening_is_reported_as_credible_may_refuse(self):
        self.ok("run", str(self.tmp / "widen.py") + ":widen", QTY_BITS="32")
        self.assertEqual({c["name"]: c["type"] for c in self.table("widen", "facts")["columns"]}["qty"], "INTEGER")
        out = self.ok("run", str(self.tmp / "widen.py") + ":widen", QTY_BITS="64")
        self.assertEqual({c["name"]: c["type"] for c in self.table("widen", "facts")["columns"]}["qty"], "BIGINT")
        if self.widening_reported:
            self.assertIn("Credible may refuse this run: it widened qty", out)
        else:
            self.assertIn("widening report unavailable on this Publisher", out)

    def test_12_a_keyless_replace_with_every_row_edited_is_accepted(self):
        self.ok("run", str(self.tmp / "keyless.py") + ":keyless")
        out = self.ok("run", str(self.tmp / "keyless.py") + ":keyless", EDIT="1")
        self.assertIn("loaded 120 inserted, 0 replaced, 0 unchanged, 120 deleted; rowCount 120", out)

    def test_13_a_local_refusal_after_staging_keeps_the_files_and_says_where(self):
        err = self.refused("run", str(self.tmp / "keyless.py") + ":keyless", COUNT="10")
        self.assertIn("ROW_DROP_GUARD: the table would shrink from 120 to 10 rows", err)
        self.assertIn("staged files kept in", err)
        staging = dlt_sync.staging_dir(self.catalog()["dataPath"], "keyless")
        self.assertTrue(any(staging.rglob("*.parquet")))
        self.ok("reset", "keyless")
        self.assertFalse(staging.exists(), "reset clears the sync's kept files")


if __name__ == "__main__":
    unittest.main()
