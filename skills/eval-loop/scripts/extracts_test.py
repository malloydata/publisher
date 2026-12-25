"""extracts.py, and the extract table kind in simulate.score."""
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import extracts  # noqa: E402
import simulate as sim  # noqa: E402

MODEL = """
source: users is duckdb.table('users.parquet') extend {
  primary_key: id
  dimension: state is upper(region)
}
source: orders is duckdb.table('orders.parquet') extend {
  join_one: users with user_id
  dimension: is_big is amount > 100 and status = 'done'
  measure:
    revenue is amount.sum()
    order_count is count()
}
"""


def row(qid, grouped=(), measures=(), filtered=(), source="orders"):
    return {"qid": qid, "count": 1, "median_ms": 1000, "served_by": {"kind": "live"},
            "query_cost_bytes": 1e9, "query": f"run: {source} -> q",
            "shape": {"sourceName": source, "groupedBy": list(grouped), "filteredBy": list(filtered),
                      "measures": list(measures)}}


class Model(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        (pathlib.Path(d.name) / "m.malloy").write_text(MODEL)
        self.model = extracts.read_model(pathlib.Path(d.name))

    def test_a_field_is_traced_to_the_columns_under_it(self):
        f = self.model["fields"]["orders"]
        self.assertEqual(extracts.base_columns("revenue", f), {"amount"})
        self.assertEqual(extracts.base_columns("is_big", f), {"amount", "status"})
        self.assertEqual(extracts.base_columns("order_count", f), set())
        self.assertEqual(extracts.base_columns("created_at", f), {"created_at"})

    def test_a_join_needs_the_key_on_both_sides(self):
        self.assertEqual(self.model["joins"]["orders"]["users"], ("users", {"user_id"}, {"id"}))
        got = extracts.needs(row("a", grouped=["users.state"], measures=["revenue"]), self.model)
        self.assertEqual(got, {"orders": {"user_id", "amount"}, "users": {"id", "region"}})

    def test_one_extract_per_source_with_the_columns_the_workload_reads(self):
        rows = [row("a", grouped=["status"], measures=["revenue"]),
                row("b", grouped=["users.state"], measures=["order_count"])]
        got = {t["source"]: t for t in extracts.propose(rows, self.model)}
        self.assertEqual(got["orders"]["columns"], ["amount", "status", "user_id"])
        self.assertEqual(got["orders"]["requires"], ["extract of users"])
        self.assertEqual(got["users"]["columns"], ["id", "region"])
        self.assertTrue(got["orders"]["model_change"])

    def test_a_source_written_as_a_query_is_extracted_as_it_is(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        (pathlib.Path(d.name) / "m.malloy").write_text("""
source: orders is duckdb.table('data/orders.csv') -> {
  select: id, region, amount
  #(column) compare="exact"
  select: note is upper(note_raw)
} extend {
  measure: revenue is amount.sum()
}
source: wide is duckdb.table('w.csv') -> { select: * } extend { measure: n is count() }
source: plain is duckdb.table('p.csv') extend { measure: n is count() }
""")
        model = extracts.read_model(pathlib.Path(d.name))
        self.assertEqual(model["query_shaped"], {"orders": ["id", "region", "amount", "note"], "wide": None})
        got = {t["source"]: t for t in extracts.propose(
            [row("a", grouped=["region"], measures=["revenue"], source="orders")]
            + [row("b", grouped=["region"], measures=["n"], source=s) for s in ("wide", "plain")],
            model)}
        # No model change, and the copy holds what the query outputs.
        self.assertEqual((got["orders"]["model_change"], got["orders"]["columns"]),
                         (False, ["amount", "id", "note", "region"]))
        self.assertEqual(extracts.annotation(got["orders"], 24.0).splitlines()[0],
                         '#(extract) into="<managed connection>.orders" freshness.window="24h"')
        self.assertNotIn("<its table>", extracts.annotation(got["orders"], 24.0))
        # `select: *` is a query too; its columns are not read off the text.
        self.assertEqual((got["wide"]["model_change"], got["wide"]["columns"]), (False, ["region"]))
        self.assertTrue(got["plain"]["model_change"])

    def test_the_annotation_sets_the_window_and_never_freshness_max(self):
        t = {"source": "orders", "columns": ["amount", "status"]}
        got = extracts.annotation(t, 24.0)
        self.assertIn('#(extract) into="<managed connection>.orders" freshness.window="24h"', got)
        self.assertNotIn("freshness.max", got)
        self.assertIn("select: amount, status", got)

    def test_a_query_fails_on_a_missing_column_or_a_live_join(self):
        ex = {"orders": {"columns": ["amount", "status"]}}
        self.assertIsNone(extracts.fails(row("a", grouped=["status"], measures=["revenue"]),
                                         self.model, ex, set()))
        self.assertIn("EXTRACT_MISSING_COLUMN", extracts.fails(row("b", grouped=["region"]),
                                                                self.model, ex, set()))
        self.assertIn("EXTRACT_JOIN_LIVE", extracts.fails(row("c", grouped=["users.state"]),
                                                           self.model, ex, {"users"}))
        # A query on a source nothing extracts is not touched.
        self.assertIsNone(extracts.fails(row("d", source="users"), self.model, ex, set()))
        # A join the caller did not name, to a source nothing extracts: the
        # join's own key is checked on the extracted side, never a KeyError.
        self.assertIn("does not select user_id",
                      extracts.fails(row("e", grouped=["users.state"]), self.model, ex, set()))
        keyed = {"orders": {"columns": ["amount", "status", "user_id"]}}
        self.assertIsNone(extracts.fails(row("f", grouped=["users.state"]), self.model, keyed, set()))


class ASourceThatExtendsAnExtractedOne(unittest.TestCase):
    """`late is orders extend { … }` reads the copy of orders."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        repo = pathlib.Path(self.tmp.name)
        (repo / "m.malloy").write_text(MODEL + "\nsource: late is orders extend {\n"
                                               "  dimension: days_late is shipped_days - 3\n}\n")
        self.model = extracts.read_model(repo)
        self.rows = [row("a", grouped=["users.state"], measures=["revenue"]),
                     row("b", source="late", grouped=["users.state", "days_late"])]
        self.obj = {**InTheSimulation.OBJ, "table_storage": "lake", "extract_model": self.model,
                    "join_aliases": {"orders": {"users": "users"}, "late": {"users": "users"}}}

    def test_it_counts_as_extracted_and_its_columns_are_in_the_copy(self):
        got = {t["source"]: t for t in extracts.propose(self.rows, self.model)}
        self.assertIn("shipped_days", got["orders"]["columns"])
        two = {s: got[s] for s in ("orders", "users")}
        self.assertIsNone(extracts.fails(self.rows[1], self.model, two, {"users"}))
        # Its columns are checked on the copy it reads; its join must still be extracted.
        short = {**two, "orders": {"columns": ["amount", "user_id"]}}
        self.assertIn("the extract of orders does not select shipped_days",
                      extracts.fails(self.rows[1], self.model, short, {"users"}))
        self.assertIn("EXTRACT_JOIN_LIVE: it reads late from an extract and users live",
                      extracts.fails(self.rows[1], self.model, {"orders": two["orders"]}, {"users"}))
        opt, preds = sim.score(self.rows, list(two.values()), self.obj, "x")
        self.assertEqual((opt["queries_failing"], opt["covered"]), (0, 2))
        self.assertEqual(preds[1]["table"], sim.table_name(two["orders"]))

    def test_the_extracts_are_scored_together_as_one_option(self):
        rollup = {"kind": "rollup", "source": "users", "grain": ["state"], "measures": [], "rows": 5}
        tables = [*extracts.propose(self.rows, self.model), rollup]
        opts, _ = sim.options(self.rows, tables, {**self.obj, "table_storage": "either"}, candidate=False)
        by = {n: o for o in opts for n in [o["option"], *(o.get("also") or [])]}
        self.assertEqual((by["all-extracts"]["queries_failing"], by["all-extracts"]["feasible"]), (0, True))
        self.assertEqual(by["extract-orders-all"]["queries_failing"], 2)
        self.assertFalse(by["all"]["feasible"])
        # `late` reads the copy of orders, so its own extract is left out.
        self.assertEqual([t["source"] for t in by["all-extracts"]["tables"]], ["orders", "users"])

    def test_an_extending_source_keeps_its_extract_when_its_parent_s_copy_does_not_answer(self):
        tables = extracts.propose(self.rows, self.model)
        for t in tables:
            if t["source"] == "orders":
                t["columns"] = [c for c in t["columns"] if c != "shipped_days"]
        opts, _ = sim.options(self.rows, tables, self.obj, candidate=False)
        (o,) = [o for o in opts if "all-extracts" in (o["option"], *(o.get("also") or []))]
        self.assertEqual((o["queries_failing"], len(o["tables"])), (0, 3))

    def test_an_extract_that_joins_an_extending_source_needs_the_copy_read_in_its_place(self):
        copies = [{"source": s, "name": f"extract of {s}", "requires": r} for s, r in (
            ("orders", []), ("late", ["extract of orders"]), ("users", ["extract of late"]))]
        self.assertEqual([(t["source"], t["requires"]) for t in extracts.least(copies, self.model)],
                         [("orders", []), ("users", ["extract of orders"])])

    def test_sources_that_extend_each_other_across_files_each_keep_their_copy(self):
        # Two files may each hold a source of one name, and the model is read by name: a extends b, and b extends a.
        ring = {**self.model, "extends": {"b": "a", "a": "b", "c": "a"}}
        copies = [{"source": s, "name": f"extract of {s}", "requires": []} for s in "abc"]
        self.assertEqual([t["source"] for t in extracts.least(copies, ring)], ["a", "b", "c"])


class InTheSimulation(Model):
    OBJ = {"objective": "weighted_ms", "max_staleness_hours": 24.0, "max_build_ms_per_day": None,
           "max_usd_per_day": None, "usd_per_tib_scanned": 6.25, "table_read_ms": 10.0}

    def obj(self):
        return {**self.OBJ, "extract_model": self.model, "baseline_live_bytes": 2e9}

    def test_an_extract_answers_in_the_lake_and_fails_what_it_cannot_answer(self):
        rows = [row("a", grouped=["status"], measures=["revenue"]), row("b", grouped=["region"])]
        t = {"kind": "extract", "source": "orders", "name": "extract of orders",
             "columns": ["amount", "status"], "grain": [], "measures": [], "rows": 1000}
        opt, preds = sim.score(rows, [t], self.obj(), "x")
        by = {p["qid"]: p for p in preds}
        self.assertEqual((by["a"]["covered"], by["a"]["ran_on"], by["a"]["fails"]), (True, sim.LAKE, False))
        # It fails; it is never run live.
        self.assertEqual((by["b"]["covered"], by["b"]["fails"]), (False, True))
        # Neither reads the warehouse, and each 0 says why.
        self.assertEqual([(by[q]["bytes"], by[q]["bytes_basis"]) for q in "ab"], [(0, "lake"), (0, "fails")])
        self.assertEqual((opt["queries_failing"], opt["queries_served_live"]), (1, 0))
        self.assertEqual(opt["live_bytes_per_day"], 0)
        self.assertIn("would fail, never run live", str(opt["why_not"]))
        # 1000 rows x 2 columns x 8 bytes.
        self.assertEqual(opt["stored_bytes_basis"], "rows x 8 bytes a column")

    def test_a_rollup_over_an_extracted_source_is_refused(self):
        rows = [row("a", grouped=["status"], measures=["revenue"])]
        ex = {"kind": "extract", "source": "orders", "columns": ["amount", "status"], "grain": [],
              "measures": [], "rows": 10}
        roll = {"kind": "rollup", "source": "orders", "grain": ["status"], "measures": ["revenue"], "rows": 5}
        opt, preds = sim.score(rows, [ex, roll], self.obj(), "x")
        self.assertEqual(preds[0]["table"], sim.table_name(ex))
        self.assertIn("a rollup on orders is refused while orders is extracted (extract_reader_stored)",
                      str(opt["why_not"]))

    def test_the_scan_ratio_is_bytes_scanned_over_the_baseline(self):
        rows = [row("a", grouped=["status"], measures=["revenue"])]
        opt, _ = sim.score(rows, [], self.obj(), "x")
        self.assertEqual((opt["live_bytes_per_day"], opt["build_bytes_per_day"]), (1e9, 0))
        self.assertEqual(opt["scan_ratio"], 0.5)
        # Today is measured against itself.
        self.assertEqual(sim.score(rows, [], self.obj(), "baseline")[0]["scan_ratio"], 1.0)

    def test_serving_decides_which_forms_are_proposed_and_storage_never_is(self):
        rows = [row("a", grouped=["status"], measures=["revenue"])]

        def kinds(mode):
            got = sim.proposed_tables(rows, {**self.obj(), "table_storage": mode})
            # No proposal ever puts a table in a storage destination by storage=.
            self.assertFalse([t for t in got if "storage=" in str(t.get("annotation"))])
            self.assertFalse([t for t in got if t["kind"] != "extract"
                              and sim.table_location(t, {"table_storage": mode}) == sim.LAKE])
            return {t["kind"] for t in got}, got
        # lake: no table in the warehouse, so extracts only.
        got, tables = kinds("lake")
        self.assertEqual(got, {"extract"})
        self.assertEqual([(t["source"], t["freshness_window_hours"]) for t in tables], [("orders", 24.0)])
        self.assertIn('#(extract) into="<managed connection>.orders" freshness.window="24h"',
                      tables[0]["annotation"])
        # either: the warehouse forms and extracts.
        self.assertEqual(kinds("either")[0], {"rollup", "materialized", "extract"})
        # warehouse: never an extract, even with --extracts.
        self.assertEqual(kinds("warehouse")[0], {"rollup", "materialized"})
        self.assertNotIn("extract", {t["kind"] for t in sim.proposed_tables(
            rows, {**self.obj(), "table_storage": "warehouse", "propose_extracts": True})})
        # An extract the model already declares is not proposed again.
        self.assertEqual(sim.proposed_tables(rows, {**self.obj(), "table_storage": "lake",
                                                    "declared": {"extracts": ["orders"]}}), [])

    def test_each_query_or_source_left_out_says_why(self):
        live = row("a", grouped=["status"], measures=["revenue"])
        unknown = {**row("b", grouped=["status"], measures=["revenue"]), "served_by": {"kind": None}}
        served = {**row("c", grouped=["status"], measures=["revenue"]), "served_by": {"kind": "rollup"}}
        obj = {**self.obj(), "table_storage": "lake"}
        sim.proposed_tables([unknown, served], obj)
        self.assertEqual(obj["extract_skips"], [
            "1 query left out (b): no path report says what answered it (a server too old to send "
            "one, or a host behind a proxy that did not), so it is not known to run live",
            "1 query left out (c): a table (rollup) already answers it"])
        why = []
        sim.extracts.propose([live], self.obj()["extract_model"], skip={"orders"}, why=why)
        self.assertEqual(why, ["orders: already extracted"])
        why = []
        self.assertEqual(sim.extracts.propose([{**live, "shape": {"sourceName": "orders"}}],
                                              self.obj()["extract_model"], why=why), [])
        self.assertEqual(why, ["orders: no column of it could be read off the queries' fields"])
        text = sim.report({"options": [], "predictions": [], "objective": self.obj(), "assumptions": [],
                           "unmergeable": [], "label": "x", "tier": "estimate", "from": "r",
                           "packageErrors": [], "extract_skips": obj["extract_skips"]})
        self.assertIn("extract not proposed: 1 query left out (c): a table (rollup) already answers it", text)


if __name__ == "__main__":
    unittest.main()
