"""history_export.py: the optimization package's tables, whole, for a managed database."""
import json
import pathlib
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import history_export as he  # noqa: E402
import optimization_package as op  # noqa: E402


class Export(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)
        self.data = op.install(self.root / "optimization-s", {"usd_per_compute_hour": 5})
        self.cols = op.APPENDED["prod_turns"][2]

    def turns(self, *ids):
        op.append(self.data / "prod_turns.csv", self.cols, [{"turn_id": i} for i in ids])

    def test_every_export_is_every_table_whole_including_empty_ones(self):
        self.turns("a", "b")
        he.export(self.data, self.root / "x")
        self.turns("c")
        m = he.export(self.data, self.root / "x")
        rows = [r["turn_id"] for r in op.read(self.root / "x" / "prod_turns.csv")]
        self.assertEqual(rows, ["a", "b", "c"])
        names = [t["table"] for t in m["tables"]]
        self.assertIn({"file": "prod_turns.csv", "table": "prod_turns", "rows": 3}, m["tables"])
        # Header-only tables go too, so the hosted model compiles from the first load.
        self.assertIn("prod_judgments", names)
        self.assertIn("attempts", names)
        self.assertEqual(json.loads((self.root / "x" / "manifest.json").read_text()), m)

    def test_the_hosted_model_reads_each_table_typed_from_the_database(self):
        text = ("source: t is duckdb.sql(\"\"\"\n  select *, 1 as k from read_csv('data/prod_turns.csv', "
                "header = true, columns = {\n    'turn_id': 'VARCHAR', 'n': 'INTEGER'})\n\"\"\")\n")
        out = he.hosted_model(text, "history")
        self.assertIn("history.sql(", out)
        self.assertNotIn("duckdb.sql(", out)
        self.assertIn('select *, 1 as k from (SELECT TRY_CAST("turn_id" AS VARCHAR) AS "turn_id", '
                      'TRY_CAST("n" AS INTEGER) AS "n" FROM prod_turns)', out)

    def test_the_hosted_package_is_a_sibling_with_both_models_and_the_app(self):
        pkg = he.write_hosted(self.root / "optimization-s", "history")
        self.assertEqual(pkg, self.root / "optimization-s-hosted")
        for m in he.MODELS:
            text = (pkg / m).read_text()
            self.assertNotIn("read_csv(", text)
            # The template's reads are placeholders; the hosted model must not
            # ship one unresolved.
            self.assertNotIn("{{", text)
        self.assertIn("prod_queries", (pkg / "history.malloy").read_text())
        self.assertTrue((pkg / "public" / "app.js").is_file())
        self.assertEqual(json.loads((pkg / "publisher.json").read_text())["name"], "optimization-s-hosted")
        self.assertFalse((self.root / "optimization-s" / "hosted").exists())

    def test_a_database_name_a_model_cannot_read_is_refused(self):
        with self.assertRaises(SystemExit):
            he.main(["--set", str(self.root), "--database", "Bad-Name"])


if __name__ == "__main__":
    unittest.main()
