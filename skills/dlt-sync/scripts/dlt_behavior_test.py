#!/usr/bin/env python3
"""What dlt 1.33.0 does that dlt-sync leans on, against real dlt and pyarrow at their pins.

    uv run --with dlt==1.33.0 --with pyarrow==26.0.1 python -m unittest dlt_behavior_test
"""
import itertools
import json
import os
import shutil
import sys
import tempfile
import unittest
import unittest.mock
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import dlt_sync

try:
    import dlt
    import pyarrow

    # Another version runs the 1.33.0-specific assertions and fails them, so it skips instead.
    DLT_AT_PINS = {"dlt": dlt.__version__, "pyarrow": pyarrow.__version__} == dlt_sync.PINS
except ImportError:
    DLT_AT_PINS = False

UTC = timezone.utc
BASE = datetime(2025, 1, 1, tzinfo=UTC)


def utc_rows(count):
    return [{"id": i, "updated_at": BASE + timedelta(hours=i), "meta": {"a": i}} for i in range(count)]


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
class DltBehaviorTests(unittest.TestCase):
    """What dlt 1.33.0 does that dlt-sync leans on."""

    def setUp(self):
        import dlt

        self.dlt = dlt
        self.work = Path(tempfile.mkdtemp(prefix="dlt-sync-test-"))
        self.addCleanup(os.environ.update, dict(os.environ))  # load_module sets DLT_PROJECT_DIR and sys.path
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

    def test_a_later_range_stages_no_row_whose_cursor_lies_in_an_earlier_ranges_window(self):
        # The source returns every row on every pull, as one that ignores the window does: the host's merge relies on each row landing in exactly one range.
        import pyarrow.parquet as pq

        resource = self.arg_declared()
        first = self.stage(resource, BASE, BASE + timedelta(hours=3), "r0")
        second = self.stage(resource, BASE + timedelta(hours=3), BASE + timedelta(hours=6), "r1")
        cursors = [row["updated_at"] for f in second for row in pq.read_table(f.path).to_pylist()]
        self.assertEqual(len(cursors), 3)
        self.assertTrue(all(BASE + timedelta(hours=3) <= c < BASE + timedelta(hours=6) for c in cursors))
        self.assertEqual(sum(f.rows for f in first), 3)

    def test_a_cursor_only_a_column_hint_declares_is_refused_at_plan_time_before_any_pull(self):
        dlt = self.dlt

        @dlt.resource(name="hinted", write_disposition="merge", primary_key="id", columns={"updated_at": {"data_type": "timestamp", "incremental": True}})
        def hinted():
            yield from utc_rows(10)

        facts = dlt_sync.introspect(hinted)
        self.assertIsNone(facts.cursor_path)
        with self.assertRaises(dlt_sync.Refusal) as refused:
            dlt_sync.spec_from_hints(facts.table, dlt_sync.snake_case(), False)
        self.assertIn("column hint", str(refused.exception))
        self.assertEqual(refused.exception.code, "type-mismatch")

    def test_a_row_with_a_null_cursor_is_staged_as_the_builder_loads_it(self):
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

    def test_a_columns_decimal_hint_is_ignored_by_the_bare_extract_as_it_is_in_the_builder(self):
        dlt = self.dlt

        @dlt.resource(
            name="dec", write_disposition="merge", primary_key="id", columns={"amt": {"data_type": "decimal", "precision": 10, "scale": 2}}
        )
        def dec(updated_at=dlt.sources.incremental("updated_at", initial_value=BASE)):
            from decimal import Decimal

            yield {"id": 1, "amt": Decimal("1.50"), "updated_at": BASE}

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

    def test_arrow_struct_list_and_map_columns_are_staged_as_json_text_like_the_builders_child(self):
        import pyarrow as pa

        kinds, text = self.staged_text(
            "nested",
            meta=pa.array([{"a": i} for i in range(3)]),
            tags=pa.array([[i, i + 1] for i in range(3)]),
            attrs=pa.array([[("k", i)] for i in range(3)], pa.map_(pa.string(), pa.int64())),
        )
        self.assertEqual([kinds[c] for c in ("meta", "tags", "attrs")], ["json", "json", "json"])
        self.assertEqual((text["meta"][0], text["tags"][1], text["attrs"][2]), ('{"a":0}', "[1,2]", '{"k":2}'))

    def test_a_plain_rows_values_that_json_lacks_are_staged(self):
        import pyarrow.parquet as pq
        from dlt.common.json import json as writer

        self.assertEqual(writer._impl_name, "simplejson")
        nan, one = float("nan"), uuid.UUID(int=1)

        @self.dlt.resource(name="plain")
        def plain():
            yield {"id": 1, "x": 1.5, "u": one, "n": {"x": nan, "y": [float("inf"), 2], "u": one}}
            yield [{"id": 2, "x": nan, "u": None, "n": {date(2026, 1, 2): 1}}]

        files, _ = dlt_sync.extract_stream(plain(), "plain", self.work / "plain", self.work)
        table = pq.read_table(files[0].path)
        self.assertEqual(table["x"].to_pylist(), [1.5, None])
        self.assertEqual(table["u"].to_pylist(), [str(one), None])
        self.assertEqual(table["n"].to_pylist(), ['{"x":null,"y":[null,2],"u":"%s"}' % one, '{"2026-01-02":1}'])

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
        self.assertIn("no space left on device " + "x" * 400, str(refused.exception))  # whole: its printer cuts it, after masking

    def test_arrow_column_names_that_snake_case_changes_are_reported(self):
        import pyarrow as pa

        dlt = self.dlt

        @dlt.resource(name="renamed", write_disposition="append")
        def renamed():
            yield pa.table({"Order Id": pa.array([1], pa.int64())})

        files, seen = dlt_sync.extract_stream(renamed, "renamed", self.work / "renamed", self.work)
        self.assertEqual(dlt_sync.renamed_fields(seen, dlt_sync.snake_case()), {"Order Id": "order_id"})
        self.assertEqual(list(files[0].columns), ["order_id"])

    def test_a_column_snake_case_lands_on_a_reserved_name_is_refused(self):
        import pyarrow as pa

        dlt = self.dlt

        @dlt.resource(name="shouting", write_disposition="append")
        def shouting():
            yield pa.table({"id": pa.array([1], pa.int64()), "ROWID": pa.array([7], pa.int64())})

        files, _ = dlt_sync.extract_stream(shouting, "shouting", self.work / "shouting", self.work)
        self.assertIn("rowid", files[0].columns)
        with self.assertRaises(dlt_sync.Refusal) as refused:
            dlt_sync.check_columns(files[0].columns, (), dlt_sync.Spec("shouting", "replace", (), None))
        self.assertIn("reserves", str(refused.exception))
        self.assertEqual(refused.exception.code, "type-mismatch")

    def test_a_column_name_is_an_identifier_exactly_when_snake_case_keeps_it(self):
        """The host holds a declared name to the pattern alone, with no Python to normalise it."""
        normalize = dlt_sync.snake_case()
        for size in range(1, 7):
            for name in map("".join, itertools.product("a1_", repeat=size)):
                if not name[0].isdigit():
                    self.assertEqual(bool(dlt_sync.IDENTIFIER.fullmatch(name)), normalize(name) == name, name)
                    if normalize(name) != name:
                        with self.assertRaises(dlt_sync.Refusal) as refused:
                            dlt_sync.check_columns({name: "string"}, (), dlt_sync.Spec("s", "replace", (), None), declared=True)
                        self.assertEqual(refused.exception.fix, f"declare it {normalize(name)}, or rename the field in the source")
        for name, taken in (("a" * 63, True), ("a" * 64, False), ("a" * 62 + "_", False), ("a\n", False), ("", False), ("1a", False), ("A", False)):
            self.assertEqual(bool(dlt_sync.IDENTIFIER.fullmatch(name)), taken, name)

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

        with self.assertRaises(dlt_sync.Refusal) as refused:
            self.stage(events, BASE, BASE + timedelta(days=1), "datetime")
        self.assertIn("unix seconds", refused.exception.fix)
        self.assertNotIn("add_map", refused.exception.fix)
        files = self.stage(events, 1767229200, 1767240000, "digits")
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


@unittest.skipUnless(DLT_AT_PINS, "needs dlt and pyarrow at their pins")
class JsonHintedTests(unittest.TestCase):
    """An inferred stream's nested columns become JSON text, a row of any size."""

    def test_a_row_past_the_built_ins_row_bound_is_converted(self):
        import pyarrow as pa

        value = {"tags": ["x" * (1 << 20)] * 17}
        batch = pa.record_batch({"id": pa.array([1]), "doc": pa.array([value])})
        for whole in (batch, pa.Table.from_batches([batch])):
            with self.subTest(type(whole).__name__):
                out = dlt_sync.json_hinted(whole).data  # with_hints wraps the item
                self.assertIsInstance(out, type(whole))
                self.assertEqual(out.column("id").to_pylist(), [1])
                self.assertEqual(json.loads(out.column("doc")[0].as_py()), value)


if __name__ == "__main__":
    unittest.main()
