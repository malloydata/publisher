"""optimization_package.py is the one definition of each table's columns.

The two models read every CSV with an explicit column list, so DuckDB never
guesses a type. Those lists are a second copy, and a column added to one copy
and not the other stops the model loading. This test holds them equal.
"""
import pathlib
import re
import shutil
import tempfile
import sys
import json
import subprocess
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import optimization_package as op  # noqa: E402
import rules  # noqa: E402

READ = re.compile(r"read_csv\('data/(\w+)\.csv'[^)]*?columns\s*=\s*\{(.*?)\}\)", re.S)


class Columns(unittest.TestCase):
    def test_no_template_spells_a_column_list_by_hand(self):
        # Every CSV a model reads comes from {{read:<table>}}, rendered from
        # the one definition: a hand-written list would be a second copy.
        for model in sorted(op.TEMPLATE.glob("*.malloy.tmpl")):
            with self.subTest(model=model.name):
                self.assertNotIn("read_csv(", model.read_text())

    def test_install_renders_every_read_with_the_tables_columns_and_types(self):
        out = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        op.install(out, {"usd_per_tib_scanned": 6.25})
        text = (out / "history.malloy").read_text()
        self.assertNotIn("{{read:", text)
        self.assertIn("read_csv('data/prod_queries.csv', header = true, columns = {'execution_id': "
                      "'VARCHAR', 'at': 'TIMESTAMP'", text)
        self.assertIn("'scenario': 'VARCHAR'", text)
        self.assertEqual(op.read(out / "data" / "price_card.csv")[0]["usd_per_tib_scanned"], "6.25")

    def test_a_placeholder_naming_no_table_is_refused(self):
        with self.assertRaises(SystemExit) as e:
            op.render("{{read:nope}}")
        self.assertIn("names no table", str(e.exception))


def model_sql(text: str, source: str) -> str:
    """The SQL inside `source: <source> is duckdb.sql(\"\"\"...\"\"\")`."""
    start = text.index(f'source: {source} is duckdb.sql("""') + len(f'source: {source} is duckdb.sql("""')
    return text[start:text.index('""")', start)]


@unittest.skipUnless(shutil.which("duckdb"), "the duckdb command line is not installed")
class PricingParity(unittest.TestCase):
    """The history model and the simulator price a query by one rule. The
    model's SQL is generated from costmodel; this runs it in DuckDB and
    requires the same dollars as costmodel.query_usd, row by row."""

    def price(self, prices, rows):
        import costmodel
        out = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        op.install(out, prices)
        cols = op.APPENDED["prod_queries"][2]
        op.append(out / "data" / "prod_queries.csv", cols, rows)
        sql = model_sql((out / "history.malloy").read_text(), "queries")
        got = subprocess.run(["duckdb", "-json", "-c", f"select execution_id, serve_usd, live_usd from ({sql}) "
                              f"order by execution_id"], cwd=out, capture_output=True, text=True)
        self.assertEqual(got.returncode, 0, got.stderr)
        by = {r["execution_id"]: r for r in json.loads(got.stdout)}
        for r in rows:
            # Where it ran is the tier that answered: an extract on the lake,
            # a rollup (a table in the warehouse) on the warehouse.
            ran_on = rules.ran_on(r["served_by"] or "live")
            want = costmodel.query_usd(ran_on, float(r["duration_ms"]),
                                       None if r["bytes_scanned"] == "" else float(r["bytes_scanned"]), prices)
            with self.subTest(row=r["execution_id"]):
                if want is None:
                    self.assertIsNone(by[r["execution_id"]]["serve_usd"])
                else:
                    self.assertAlmostEqual(by[r["execution_id"]]["serve_usd"], want, places=12)
        return by

    ROWS = [
        {"execution_id": "big", "at": "2026-11-29 10:00:00", "served_by": "live", "duration_ms": "900",
         "bytes_scanned": str(2 ** 40), "shape_key": "k1", "source": "s"},
        {"execution_id": "small", "at": "2026-11-29 10:00:00", "served_by": "live", "duration_ms": "300",
         "bytes_scanned": "1000", "shape_key": "k2", "source": "s"},
        {"execution_id": "cached", "at": "2026-11-29 10:00:00", "served_by": "live", "duration_ms": "200",
         "bytes_scanned": "0", "shape_key": "k1", "source": "s"},
        {"execution_id": "unknown", "at": "2026-11-29 10:00:00", "served_by": "live", "duration_ms": "200",
         "bytes_scanned": "", "shape_key": "k3", "source": "s"},
        {"execution_id": "table", "at": "2026-11-29 10:00:00", "served_by": "rollup", "duration_ms": "40",
         "bytes_scanned": "", "shape_key": "k2", "source": "s"},
        {"execution_id": "extract", "at": "2026-11-29 10:00:00", "served_by": "extract", "duration_ms": "40",
         "bytes_scanned": "", "shape_key": "k2", "source": "s"},
    ]

    def test_bigquery_by_bytes(self):
        by = self.price({"usd_per_tib_scanned": 6.25, "lake_usd_per_compute_hour": 2.4}, self.ROWS)
        self.assertAlmostEqual(by["big"]["serve_usd"], 6.25)
        # A query a table answered costs, live, what its own shape scanned live.
        self.assertAlmostEqual(by["table"]["live_usd"], by["small"]["serve_usd"])
        # A rollup is in the warehouse: its unreported bytes leave its cost
        # unknown, not priced as lake time. An extract is lake time.
        self.assertIsNone(by["table"]["serve_usd"])
        self.assertAlmostEqual(by["extract"]["serve_usd"], 40 / 3.6e6 * 2.4)

    def test_a_row_stored_with_the_old_lake_spelling_is_priced_in_the_lake(self):
        import costmodel
        out = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        prices = {"usd_per_tib_scanned": 6.25, "lake_usd_per_compute_hour": 2.4}
        op.install(out, prices)
        op.append(out / "data" / "prod_queries.csv", op.APPENDED["prod_queries"][2], [
            {"execution_id": "old", "at": "2026-11-29 10:00:00", "served_by": "materialized",
             "engine": rules.LEGACY_LAKE, "duration_ms": "40", "bytes_scanned": "", "shape_key": "k", "source": "s"}])
        sql = model_sql((out / "history.malloy").read_text(), "queries")
        got = subprocess.run(["duckdb", "-json", "-c", f"select ran_on, serve_usd from ({sql})"],
                             cwd=out, capture_output=True, text=True)
        self.assertEqual(got.returncode, 0, got.stderr)
        row = json.loads(got.stdout)[0]
        self.assertEqual(row["ran_on"], rules.LAKE)
        self.assertAlmostEqual(row["serve_usd"], costmodel.query_usd(rules.LAKE, 40.0, None, prices))

    def test_a_warehouse_billed_by_time(self):
        self.price({"usd_per_compute_hour": 3.6, "lake_usd_per_compute_hour": 2.4}, self.ROWS)

    def test_a_warehouse_billed_by_uptime_has_no_per_query_cost(self):
        self.price({"warehouse_billing": "uptime", "usd_per_compute_hour": 3.6}, self.ROWS[:1])


@unittest.skipUnless(shutil.which("duckdb"), "the duckdb command line is not installed")
class PredictedRowsStayOut(unittest.TestCase):
    """A simulation writes its forecasts into the same history tables with a
    scenario other than `actual`. Every existing reader must see only what
    happened, so adding a forecast changes no view and no Python reader."""

    def test_a_predicted_row_changes_no_reader(self):
        out = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        op.install(out, {"usd_per_tib_scanned": 6.25})
        data = out / "data"
        actual = dict(PricingParity.ROWS[0], scenario="")  # stored before scenario existed
        op.append(data / "prod_queries.csv", op.APPENDED["prod_queries"][2], [actual])
        text = (out / "history.malloy").read_text()

        def rows(source):
            got = subprocess.run(["duckdb", "-json", "-c", f"select * from ({model_sql(text, source)})"],
                                 cwd=out, capture_output=True, text=True)
            self.assertEqual(got.returncode, 0, got.stderr)
            return got.stdout

        before = {s: rows(s) for s in ("queries", "latency", "workload")}
        before_py = op.read_actual(data / "prod_queries.csv")
        forecast = dict(PricingParity.ROWS[1], execution_id="pred|1|opt|q", scenario="opt")
        op.append(data / "prod_queries.csv", op.APPENDED["prod_queries"][2], [forecast])
        self.assertEqual(len(op.read(data / "prod_queries.csv")), 2)
        self.assertEqual(op.read_actual(data / "prod_queries.csv"), before_py)
        for s, want in before.items():
            with self.subTest(source=s):
                self.assertEqual(rows(s), want)

    def test_actual_names_only_a_table_with_a_scenario(self):
        with self.assertRaises(SystemExit) as e:
            op.render("{{actual:prod_turns}}")
        self.assertIn("has no scenario column", str(e.exception))


@unittest.skipUnless(shutil.which("duckdb"), "the duckdb command line is not installed")
class Scenarios(unittest.TestCase):
    """simulate --to-history writes a forecast as history rows; `scenarios`
    reads a forecast and what happened with the same measures."""

    def test_a_forecast_and_actual_days_side_by_side(self):
        import simulate
        out = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        op.install(out, {"usd_per_tib_scanned": 6.25, "lake_usd_per_compute_hour": 3.6})
        data = out / "data"
        live = {"at": "2026-11-28 10:00:00", "served_by": "live", "duration_ms": "2000",
                "bytes_scanned": str(2 ** 40), "source": "s", "model_version": "1.0.0", "status": "ok"}
        op.append(data / "prod_queries.csv", op.APPENDED["prod_queries"][2],
                  [dict(live, execution_id="a1"), dict(live, execution_id="a2")])
        sim = {"label": "sim-1", "objective": {"table_storage": "lake"},
               "options": [{"option": "A", "refreshes_per_day": 1,
                            "builds": [{"table": "t1", "kind": "materialized", "source": "s", "grain": "",
                                        "ms": 1000, "bytes": 2 ** 40, "location": "lake"}]}],
               "predictions": [{"option": "A", "qid": "q1", "source": "s", "count": 2, "bytes": 0,
                                "predicted_ms": 50, "low_ms": 40, "high_ms": 80,
                                "answered_by": "materialized", "table": "t1", "ran_on": "lake"}]}
        q, b = simulate.history_rows(sim, "pkg", "2026-11-29 00:00:00")
        self.assertEqual([r["scenario"] for r in q + b], ["sim-1:A"] * 3)
        op.append(data / "prod_queries.csv", op.APPENDED["prod_queries"][2], q)
        op.append(data / "prod_table_builds.csv", op.APPENDED["prod_table_builds"][2], b)
        sql = model_sql((out / "history.malloy").read_text(), "scenarios")
        got = subprocess.run(["duckdb", "-json", "-c", f"select * from ({sql}) order by scenario"],
                             cwd=out, capture_output=True, text=True)
        self.assertEqual(got.returncode, 0, got.stderr)
        rows = {r["scenario"]: r for r in json.loads(got.stdout)}
        self.assertEqual(set(rows), {"actual", "sim-1:A"})
        a, f = rows["actual"], rows["sim-1:A"]
        self.assertEqual((a["query_count"], a["serve_seconds"], a["table_share"]), (2, 4.0, 0.0))
        self.assertAlmostEqual(a["total_usd"], 12.5)
        self.assertEqual((f["query_count"], f["serve_seconds"], f["serve_seconds_high"]), (2, 0.1, 0.16))
        self.assertEqual((f["table_share"], f["build_count"]), (1.0, 1))
        # Two reads of a copy in the lake plus one build: 1 TiB scanned on
        # the warehouse and its second of writing in the lake.
        self.assertAlmostEqual(f["build_usd"], 6.25 + 1.0 / 3600 * 3.6)
        self.assertAlmostEqual(f["total_usd"], f["build_usd"] + 2 * 0.05 / 3600 * 3.6)


class SharedPriceCard(unittest.TestCase):
    def test_a_set_that_prices_nothing_keeps_the_card(self):
        out = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        data = op.install(out, {"usd_per_tib_scanned": 6.25})
        self.assertEqual(op.install(out, {}), data)
        self.assertEqual(op.read(data / "price_card.csv")[0]["usd_per_tib_scanned"], "6.25")


    def test_a_card_with_the_old_host_named_columns_keeps_its_prices(self):
        out = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        data = op.install(out, {"usd_per_tib_scanned": 6.25})
        (data / "price_card.csv").write_text("usd_per_tib_scanned,credible_usd_per_compute_hour\n6.25,2.4\n")
        op.install(out, {})
        card = op.read(data / "price_card.csv")[0]
        self.assertEqual((card["usd_per_tib_scanned"], card["lake_usd_per_compute_hour"]), ("6.25", "2.4"))
        self.assertNotIn("credible_usd_per_compute_hour", card)


class Append(unittest.TestCase):
    def setUp(self):
        self.dir = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir, True)

    def test_a_table_that_gained_a_column_keeps_its_rows_and_new_rows_line_up(self):
        path = self.dir / "t.csv"
        op.append(path, ("a", "b"), [{"a": "1", "b": "2"}])
        op.append(path, ("a", "x", "b"), [{"a": "3", "x": "9", "b": "4"}])
        self.assertEqual(path.read_text().splitlines()[0], "a,x,b")
        self.assertEqual(op.read(path), [{"a": "1", "x": "", "b": "2"}, {"a": "3", "x": "9", "b": "4"}])

    def test_a_dropped_column_is_refused_not_lost(self):
        path = self.dir / "t.csv"
        op.append(path, ("a", "b"), [{"a": "1", "b": "2"}])
        with self.assertRaises(SystemExit) as e:
            op.append(path, ("a",), [])
        self.assertIn("column(s) b", str(e.exception))
        self.assertEqual(op.read(path), [{"a": "1", "b": "2"}])


if __name__ == "__main__":
    unittest.main()
