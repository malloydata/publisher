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
from unittest import mock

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


APP = op.TEMPLATE / "public" / "app.js"


class AppLists(unittest.TestCase):
    """What the optimization app shows as a headline, and what it says when a
    query fails. The Malloy views are checked on their text (compiling Malloy
    needs a server); the SQL under tag_scores runs in DuckDB."""

    @unittest.skipUnless(shutil.which("duckdb"), "the duckdb command line is not installed")
    def test_by_tag_reads_only_the_newest_full_main_line_run(self):
        out = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        data = op.install(out, {})
        run = lambda name, day, **kw: {"run": name, "kind": "run", "version": "1", "experiment": "",  # noqa: E731
                                        "started": f"2026-12-0{day} 00:00:00", "full": "true", "status": "complete", **kw}
        runs = [run("old", 1), run("aborted", 2, status="aborted"), run("slice", 3, kind="slice", full="false"),
                run("experiment", 4, experiment="exp")]
        op.append(data / "runs.csv", tuple(op.REBUILT["runs"]), runs)
        op.append(data / "tag_scores.csv", tuple(op.REBUILT["tag_scores"]),
                  [{"run": r["run"], "tag": "t", "passed": 1, "decided": 2} for r in runs])
        sql = model_sql((out / "optimization.malloy").read_text(), "tag_scores")
        got = subprocess.run(["duckdb", "-json", "-c", f"select run from ({sql}) where latest_full"],
                             cwd=out, capture_output=True, text=True)
        self.assertEqual(got.returncode, 0, got.stderr)
        self.assertEqual([r["run"] for r in json.loads(got.stdout)], ["old"])
        model = (op.TEMPLATE / "optimization.malloy.tmpl").read_text()
        by_tag = model[model.index("view: by_tag is {"):]
        self.assertIn("where: latest_full", by_tag[:by_tag.index("}")])

    def test_the_headline_score_is_the_newest_full_main_line_run(self):
        model = (op.TEMPLATE / "optimization.malloy.tmpl").read_text()
        view = model[model.index("view: latest_full_run is {"):]
        view = view[:view.index("}")]
        for want in ("run.`full` = true", "run.line = 'main'", "run.status = 'complete'", "order_by: started desc",
                     "limit: 1"):
            self.assertIn(want, view)
        self.assertIn('q("run: answers -> latest_full_run")', APP.read_text())

    def test_every_query_result_is_checked_for_an_error_before_its_rows(self):
        # A failed query must show its error, never read as "nothing yet".
        app = APP.read_text()
        unchecked = [app[max(0, m.start() - 60):m.end()].splitlines()[-1].strip()
                     for m in re.finditer(r"\b(\w+)\.rows\b", app)
                     if m.group(1) != "rows" and f"{m.group(1)}.error" not in app[max(0, m.start() - 400):m.start()]]
        self.assertEqual(unchecked, [])

    def test_the_app_and_model_name_no_one_warehouse(self):
        # The package serves any warehouse the cost model prices.
        for f in (APP, op.TEMPLATE / "optimization.malloy.tmpl", op.TEMPLATE / "public" / "index.html"):
            with self.subTest(file=f.name):
                self.assertNotIn("BigQuery", f.read_text())

    def test_a_list_the_model_cuts_says_so(self):
        model = (op.TEMPLATE / "optimization.malloy.tmpl").read_text()
        app = APP.read_text()
        for view, total in (("answers -> by_run", "answers -> run_total"), ("runs -> newest", "runs -> total"),
                            ("routines -> latest", "routines -> total")):
            with self.subTest(view=view):
                self.assertIn(f'q("run: {view}")', app)
                self.assertIn(f'q("run: {total}")', app)
        self.assertNotIn('q("run: runs -> timeline")', app)
        self.assertIn("limit: 100", model[model.index("view: by_run is {"):][:600])


class SharedPriceCard(unittest.TestCase):
    def test_a_set_that_prices_nothing_keeps_the_card(self):
        out = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        data = op.install(out, {"usd_per_tib_scanned": 6.25})
        self.assertEqual(op.install(out, {}), data)
        self.assertEqual(op.read(data / "price_card.csv")[0]["usd_per_tib_scanned"], "6.25")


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

    def test_an_upgrade_that_fails_part_way_keeps_the_stored_rows(self):
        path = self.dir / "t.csv"
        op.append(path, ("a", "b"), [{"a": "1", "b": "2"}, {"a": "3", "b": "4"}])
        before = path.read_text()
        real = op.csv.DictWriter

        class Breaks(real):
            def writerows(self, rows):
                self.writerow(rows[0])
                raise OSError("disk full")
        with mock.patch.object(op.csv, "DictWriter", Breaks), self.assertRaises(OSError):
            op.append(path, ("a", "x", "b"), [])
        self.assertEqual(path.read_text(), before)
        self.assertEqual(sorted(f.name for f in self.dir.iterdir()), ["t.csv"])

    def test_a_dropped_column_is_refused_not_lost(self):
        path = self.dir / "t.csv"
        op.append(path, ("a", "b"), [{"a": "1", "b": "2"}])
        with self.assertRaises(SystemExit) as e:
            op.append(path, ("a",), [])
        self.assertIn("column(s) b", str(e.exception))
        self.assertEqual(op.read(path), [{"a": "1", "b": "2"}])


if __name__ == "__main__":
    unittest.main()


class PerDayCountsAreFractions(unittest.TestCase):
    """The same rule as PerDayCountsSurvive, with no duckdb CLI, so it runs in CI."""

    def test_per_day_counts_are_typed_double(self):
        for table in ("timings", "option_queries"):
            with self.subTest(table=table):
                self.assertEqual(op.REBUILT_TYPES[table]["count"], "DOUBLE")


@unittest.skipUnless(shutil.which("duckdb"), "the duckdb command line is not installed")
class PerDayCountsSurvive(unittest.TestCase):
    """A workload built from logs counts runs a day, which can be a fraction
    (three runs over a week is 0.4286). The count goes through a replay's
    results and a simulation's forecasts into the history tables, and the
    model reads it back with the typed read: a whole-number type would read
    it as 0, and every per-day figure would be wrong."""

    def test_a_fractional_runs_a_day_is_read_back_as_written(self):
        import contextlib
        import io
        import build_history
        import query_replay
        import workload_from_logs as wl
        from build_run_package import write_csv
        tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp, True)
        rows = tmp / "rows.jsonl"
        rows.write_text("".join(json.dumps({"package": "p", "modelPath": "m.malloy", "query": "run: a -> b",
                                            "at": f"2026-11-0{d}T10:00:00Z"}) + "\n" for d in (1, 4, 8)))
        with contextlib.redirect_stdout(io.StringIO()) as out, contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(wl.main(["--package", "p", "--rows", str(rows)]), 0)
        (tmp / "workload.jsonl").write_text(out.getvalue())
        [q] = query_replay.workload(tmp / "workload.jsonl", "m.malloy")
        self.assertEqual(q["count"], 0.4286)
        # A replay's results line carries the workload's count, as query_replay writes it.
        run = tmp / "run"
        run.mkdir()
        (run / "results.jsonl").write_text(json.dumps(
            {"qid": q["qid"], "query": q["query"], "modelPath": "m.malloy", "median_ms": 100.0,
             "count": q["count"]}) + "\n")
        timings = build_history.timing_rows(run, {"phase": "query-replay"})
        # A simulation's forecast carries it too.
        sim = tmp / "simulations" / "s1"
        sim.mkdir(parents=True)
        (sim / "options.json").write_text(json.dumps({"label": "s1", "options": [{"option": "baseline"}],
            "predictions": [{"option": "baseline", "qid": q["qid"], "count": q["count"],
                             "before_ms": 100.0, "predicted_ms": 100.0}]}))
        _, preds = build_history.option_rows(tmp)
        data = tmp / "data"
        data.mkdir()
        write_csv(data / "timings.csv", timings, list(op.REBUILT["timings"]))
        write_csv(data / "option_queries.csv", preds, list(op.REBUILT["option_queries"]))
        for table in ("timings", "option_queries"):
            with self.subTest(table=table):
                got = subprocess.run(["duckdb", "-json", "-c", f'select "count" from {op.read_csv_sql(table)}'],
                                     cwd=tmp, capture_output=True, text=True)
                self.assertEqual(got.returncode, 0, got.stderr)
                self.assertEqual(json.loads(got.stdout), [{"count": 0.4286}])
