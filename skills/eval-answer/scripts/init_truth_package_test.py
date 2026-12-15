#!/usr/bin/env python3
"""Tests for init_truth_package. Stdlib only: python3 init_truth_package_test.py"""
import os
import pathlib
import unittest

import init_truth_package as itp
from init_truth_package import stem


class StemTests(unittest.TestCase):
    def test_file_path_names_the_file_not_the_extension(self):
        # The regression. Every table in a parquet package scaffolded as
        # t_parquet, t_parquet_2, ... because the split ran before the
        # extension strip, and a golden author cannot write against those.
        self.assertEqual(stem("data/users.parquet"), "t_users")
        self.assertEqual(stem("data/order_items.parquet"), "t_order_items")

    def test_a_whole_package_of_one_file_type_gets_distinct_names(self):
        refs = ["data/users.parquet", "data/products.parquet",
                "data/inventory_items.parquet", "data/order_items.parquet"]
        self.assertEqual(len({stem(r) for r in refs}), 4)

    def test_warehouse_ref_still_takes_the_last_dot_segment(self):
        self.assertEqual(stem("analytics.public.orders"), "t_orders")
        self.assertEqual(stem("orders"), "t_orders")

    def test_bare_filename_without_a_directory(self):
        self.assertEqual(stem("users.parquet"), "t_users")

    def test_prefix_noise_is_trimmed(self):
        self.assertEqual(stem("data/fact_sales.csv"), "t_sales")
        self.assertEqual(stem("/abs/path/dim_date.parquet"), "t_date")
        self.assertEqual(stem("warehouse.dim_user"), "t_user")

    def test_dots_inside_a_filename_survive(self):
        # `.parquet` is the extension; `.b` is part of the name.
        self.assertEqual(stem("data/a.b.parquet"), "t_a_b")

    def test_path_with_no_extension(self):
        self.assertEqual(stem("data/users"), "t_users")

    def test_every_other_extension_we_know(self):
        for ext in ("csv", "tsv", "json", "jsonl", "ndjson", "orc", "avro"):
            self.assertEqual(stem(f"data/events.{ext}"), "t_events", ext)



class RefsWorkOnceServed(unittest.TestCase):
    """Publisher serves a COPY of the truth package, so refs must survive it."""

    def setUp(self):
        import tempfile
        self.root = pathlib.Path(tempfile.mkdtemp()).resolve()
        self.pkg = self.root / "model"
        (self.pkg / "data").mkdir(parents=True)
        (self.pkg / "publisher.json").write_text("{}")
        (self.root / "shared").mkdir()

    def test_a_data_dir_ref_keeps_its_form_and_the_dir_is_linked(self):
        src = self.pkg / "m.malloy"
        self.assertEqual(itp.place_ref(self.pkg, src, "data/u.parquet"),
                         ("data/u.parquet", "data"))

    def test_a_ref_out_of_the_package_becomes_absolute(self):
        src = self.pkg / "m.malloy"
        self.assertEqual(itp.place_ref(self.pkg, src, "../shared/u.parquet"),
                         (str(self.root / "shared" / "u.parquet"), None))

    def test_a_symlinked_data_file_keeps_its_relative_form(self):
        # The download is kept outside the package and the package's data/
        # holds a symlink to it. Resolving the link put the ref outside the
        # package, so it became an absolute path the DuckDB sandbox refuses.
        (self.root / "shared" / "u.parquet").write_text("")
        (self.pkg / "data" / "u.parquet").symlink_to(self.root / "shared" / "u.parquet")
        src = self.pkg / "m.malloy"
        self.assertEqual(itp.place_ref(self.pkg, src, "data/u.parquet"),
                         ("data/u.parquet", "data"))

    def test_a_dot_dot_after_a_symlinked_directory_names_the_file_the_os_opens(self):
        # data/link -> ../shared/sub: data/link/../u.parquet is shared/u.parquet,
        # not data/u.parquet, which folding the text gave.
        (self.root / "shared" / "sub").mkdir()
        (self.pkg / "data" / "link").symlink_to(self.root / "shared" / "sub")
        (self.pkg / "data" / "u.parquet").write_text("a")
        (self.root / "shared" / "u.parquet").write_text("b")
        src = self.pkg / "m.malloy"
        self.assertEqual(itp.place_ref(self.pkg, src, "data/link/../u.parquet"),
                         (str(self.root / "shared" / "u.parquet"), None))

    def test_a_dot_dot_inside_a_symlinked_data_dir_keeps_its_relative_form(self):
        # data -> ../shared: data/sub/../u.parquet and data/u.parquet are the
        # same file, so the ref stays relative and data/ is copied in.
        (self.pkg / "data").rmdir()
        (self.root / "shared" / "sub").mkdir()
        (self.root / "shared" / "u.parquet").write_text("b")
        (self.pkg / "data").symlink_to(self.root / "shared")
        src = self.pkg / "m.malloy"
        self.assertEqual(itp.place_ref(self.pkg, src, "data/sub/../u.parquet"),
                         ("data/u.parquet", "data"))

    def test_main_hard_links_the_file_a_symlinked_data_file_names(self):
        (self.root / "shared" / "u.parquet").write_text("rows")
        (self.pkg / "data" / "u.parquet").symlink_to(self.root / "shared" / "u.parquet")
        (self.pkg / "m.malloy").write_text(
            "source: u is duckdb.table('data/u.parquet')\n")
        out = self.root / "truth"
        itp.main(["--package", str(self.pkg), "--out", str(out), "--name", "t"])
        copied = out / "data" / "u.parquet"
        self.assertFalse(copied.is_symlink())
        self.assertEqual(copied.read_text(), "rows")
        self.assertIn("'data/u.parquet'", (out / "truth.malloy").read_text())

    def test_a_dir_holding_models_is_not_linked(self):
        (self.pkg / "models").mkdir()
        (self.pkg / "models" / "x.malloy").write_text("")
        src = self.pkg / "models" / "x.malloy"
        self.assertEqual(itp.place_ref(self.pkg, src, "u.parquet"),
                         (str(self.pkg / "models" / "u.parquet"), None))

    def test_a_ref_written_from_the_package_root_is_not_resolved_against_its_own_folder(self):
        # A model in `_shared/` names its data relative to the package root:
        # `_shared/data/u.parquet`. Resolved against `_shared/` itself that is
        # `_shared/_shared/data/u.parquet`, which does not exist.
        (self.pkg / "_shared" / "data").mkdir(parents=True)
        (self.pkg / "_shared" / "data" / "u.parquet").write_text("")
        (self.pkg / "_shared" / "x.malloy").write_text("")
        src = self.pkg / "_shared" / "x.malloy"
        served, _ = itp.place_ref(self.pkg, src, "_shared/data/u.parquet")
        self.assertEqual(pathlib.Path(served),
                         self.pkg / "_shared" / "data" / "u.parquet")

    def test_a_ref_beside_its_model_still_resolves_against_that_folder(self):
        (self.pkg / "models").mkdir()
        (self.pkg / "models" / "x.malloy").write_text("")
        (self.pkg / "models" / "u.parquet").write_text("")
        served, _ = itp.place_ref(self.pkg, self.pkg / "models" / "x.malloy",
                                  "u.parquet")
        self.assertEqual(pathlib.Path(served), self.pkg / "models" / "u.parquet")

    def test_a_warehouse_table_is_left_alone(self):
        self.assertEqual(itp.place_ref(self.pkg, self.pkg / "m.malloy",
                                       "analytics.public.orders"),
                         ("analytics.public.orders", None))

    def test_main_copies_the_data_dir_and_never_symlinks_it(self):
        """Publisher's DuckDB sandbox refuses a file reached through a symlink
        that leads outside the package, so a linked data/ loaded nothing."""
        (self.pkg / "m.malloy").write_text(
            "source: u is duckdb.table('data/u.parquet')\n")
        out = self.root / "truth"
        itp.main(["--package", str(self.pkg), "--out", str(out), "--name", "t"])
        self.assertFalse((out / "data").is_symlink())
        self.assertTrue((out / "data").is_dir())
        for f in (self.pkg / "data").rglob("*"):
            copied = out / "data" / f.relative_to(self.pkg / "data")
            self.assertFalse(copied.is_symlink())
            self.assertEqual(copied.exists(), True)
        self.assertIn("duckdb.table('data/u.parquet')", (out / "truth.malloy").read_text())


class TheTruthDirIsRelativeToTheSet(unittest.TestCase):
    """eval.toml is committed with the set: an absolute package_dir names one
    person's machine. The closing line gives a path from the set."""

    def test_a_path_from_the_set(self):
        sets = pathlib.Path("/work/repo/evals")
        self.assertEqual(itp.truth_dir_line(sets / "truth", sets / "tour"),
                         '`[truth] package_dir = "../truth"` in the set\'s eval.toml.')
        self.assertIn("nothing in eval.toml", itp.truth_dir_line(sets / "tour" / "truth-package", sets / "tour"))

    def test_with_no_set_it_says_how_to_write_one_and_never_an_absolute_path(self):
        line = itp.truth_dir_line(pathlib.Path("/work/truth"), None)
        self.assertIn("from the set's folder", line)
        self.assertNotIn('package_dir = "/', line)


class OutMustBeOutsideThePackage(unittest.TestCase):
    """A truth package inside the model package is served by the model server."""

    def test_an_out_inside_the_package_is_refused(self):
        import tempfile
        pkg = pathlib.Path(tempfile.mkdtemp()) / "model"
        pkg.mkdir()
        (pkg / "publisher.json").write_text("{}")
        with self.assertRaises(SystemExit) as e:
            itp.main(["--package", str(pkg), "--out", str(pkg / "evals" / "truth"),
                      "--name", "t"])
        self.assertIn("is inside the model package", str(e.exception))
        self.assertFalse((pkg / "evals").exists())




class WhatTheTruthModelCannotCarry(unittest.TestCase):
    """A sql() source and a JSON column were dropped with no word: a set's
    author found out only when 11 of 14 derivations failed."""

    def setUp(self):
        import tempfile
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.pkg = self.tmp / "pkg"
        self.pkg.mkdir()
        (self.pkg / "publisher.json").write_text('{"name": "p"}')
        (self.pkg / "m.malloy").write_text(
            "source: orders is bq.table('shop.orders')\n"
            'source: events is bq.sql("""select * from analytics.events_2*""")\n'
            'source: recent is pg.sql("""select * from logs where at > now() - interval 1 day""")\n'
            "source: s is orders extend {\n"
            "  dimension: country is json_value!(payload, '$.geo.country')\n"
            "  dimension: raw is to_json_string!(attrs)\n}\n")

    def tearDown(self):
        import shutil
        shutil.rmtree(self.tmp, ignore_errors=True)

    def run_it(self):
        import contextlib
        import io
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            itp.main(["--package", str(self.pkg), "--out", str(self.tmp / "truth"), "--name", "t"])
        return out.getvalue()

    def test_a_whole_table_sql_source_is_carried_and_the_rest_are_named(self):
        said = self.run_it()
        truth = (self.tmp / "truth" / "truth.malloy").read_text()
        self.assertIn('bq.sql("""select * from analytics.events_2*""")', truth)
        self.assertNotIn("interval 1 day\"\"\")", truth.split("// NOT CARRIED")[0])
        self.assertIn("not carried: pg m.malloy", said)
        readme = (self.tmp / "truth" / "README.md").read_text()
        self.assertIn("## Sources not carried over", readme)
        self.assertIn("select * from logs where", readme)

    def test_json_parses_are_named_with_the_dimension_to_add(self):
        said = self.run_it()
        self.assertIn("parses JSON column `payload` with json_value at $.geo.country", said)
        self.assertIn("parses JSON column `attrs` with to_json_string", said)
        truth = (self.tmp / "truth" / "truth.malloy").read_text()
        self.assertIn("dimension: payload_geo_country is json_value!(payload, '$.geo.country')", truth)
        self.assertIn("## JSON columns to add", (self.tmp / "truth" / "README.md").read_text())

    def test_json_columns_reads_malloy_and_sql_calls(self):
        self.assertEqual(itp.json_columns("x is json_value!string(p, '$.a')\n// json_value!(c, '$.z')\n"
                                          "select JSON_EXTRACT_SCALAR(t.meta, '$.k')"),
                         [("json_value", "p", "$.a"), ("json_extract_scalar", "t.meta", "$.k")])



class JsonFormsByDialect(unittest.TestCase):
    """One parse per form each dialect writes; operators only in SQL."""

    def cols(self, text, dialects=None):
        return [(fn, col, path) for fn, col, path in itp.json_columns(text, dialects)]

    def test_bigquery(self):
        self.assertEqual(self.cols("dimension: c is json_value!(payload, '$.a')\n"
                                   "dimension: s is to_json_string!(attrs)"),
                         [("json_value", "payload", "$.a"), ("to_json_string", "attrs", None)])

    def test_postgres_functions_and_operators(self):
        text = ("dimension: k is jsonb_extract_path_text!(data, 'kind')\n"
                'source: e is pg.sql("""select data->>\'kind\' as k, data #>> \'{a,b}\' as ab, '
                'json_extract_path_text(meta, \'x\') from events""")\n'
                "source: x is e -> { group_by: k }")
        got = self.cols(text)
        self.assertIn(("jsonb_extract_path_text", "data", "kind"), got)
        self.assertIn(("->>", "data", "kind"), got)
        self.assertIn(("#>>", "data", "{a,b}"), got)
        self.assertIn(("json_extract_path_text", "meta", "x"), got)
        self.assertFalse([g for g in got if g[1] == "e"])     # Malloy's own -> is not a parse

    def test_snowflake_functions_and_the_path_syntax_when_the_connection_says_so(self):
        text = ('source: e is sf.sql("""select payload:geo.country::string as c, '
                'get_path(attrs, \'a.b\'), parse_json(raw) from t where ts > \'2026-01-01 00:00\'""")')
        got = self.cols(text, {"sf": "snowflake"})
        self.assertIn((":", "payload", "geo.country"), got)
        self.assertIn(("get_path", "attrs", "a.b"), got)
        self.assertIn(("parse_json", "raw", None), got)
        self.assertFalse([g for g in got if g[0] == ":" and g[1] != "payload"])
        self.assertNotIn((":", "payload", "geo.country"), self.cols(text))   # dialect not known

    def test_duckdb(self):
        text = ('dimension: n is json_extract_string!(doc, \'$.name\')\n'
                'source: e is duckdb.sql("""select doc->>\'$.id\' as id from read_json(\'x.json\')""")')
        got = self.cols(text)
        self.assertIn(("json_extract_string", "doc", "$.name"), got)
        self.assertIn(("->>", "doc", "$.id"), got)

    def test_dialects_are_read_from_the_publisher_config(self):
        import json as _json
        import tempfile
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "pkg").mkdir()
        (d / "publisher.config.json").write_text(_json.dumps(
            {"environments": [{"name": "e", "connections": [{"name": "sf", "type": "snowflake"}]}]}))
        self.assertEqual(itp.connection_dialects(d / "pkg"), {"sf": "snowflake"})


class RawTableBehindASource(WhatTheTruthModelCannotCarry):
    def setUp(self):
        super().setUp()
        (self.pkg / "m.malloy").write_text(
            "source: orders is bq.table('shop.orders')\n"
            'source: events is bq.sql("""select event_name, (select value from unnest(params)) as v '
            'from `proj.analytics.events_2*` where event_name = \'purchase\'""")\n'
            'source: both is bq.sql("""select * from shop.a join shop.b using (id)""")\n'
            'source: again is bq.sql("""select id, total from shop.orders where total > 0""")\n')

    def test_the_one_table_a_reshaping_source_reads_is_carried_whole(self):
        said = self.run_it()
        truth = (self.tmp / "truth" / "truth.malloy").read_text()
        self.assertIn('source: t_events_2 is bq.sql("""select * from `proj.analytics.events_2*`""")', truth)
        self.assertIn("// raw table behind a not-carried source (m.malloy:", truth)
        self.assertIn("the raw table behind a not-carried source", said)
        sources = [l for l in truth.splitlines() if l.startswith("source:")]
        self.assertFalse([l for l in sources if "shop.a" in l or "shop.b" in l])  # two tables: none
        self.assertEqual([l for l in sources if "shop.orders" in l],              # already a table() source
                         ["source: t_orders is bq.table('shop.orders')"])

    def test_a_truth_source_already_there_is_not_repeated(self):
        self.run_it()
        truth = (self.tmp / "truth" / "truth.malloy").read_text()
        self.assertFalse([l for l in truth.splitlines()
                          if l.startswith("source:") and "select * from shop.orders" in l])

    test_a_whole_table_sql_source_is_carried_and_the_rest_are_named = None
    test_json_parses_are_named_with_the_dimension_to_add = None

if __name__ == "__main__":
    os.chdir(os.path.dirname(__file__))
    unittest.main()
