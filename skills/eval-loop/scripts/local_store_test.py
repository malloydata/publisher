"""record.local_load: batches merged into the local store's Parquet files.

The history model reads each `<table>.parquet` in the store while R writes it,
so a file must be replaced whole or not at all. (Other local-store tests are in
record_test.py, PushTest.) Needs DuckDB, as the writer does.
"""
import contextlib
import io
import os
import pathlib
import shutil
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import record  # noqa: E402


class LocalLoad(unittest.TestCase):
    def setUp(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI: the local store is Parquet")
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(self.tmp / "batches", "case", "s", [{"target": "t", "qid": "a", "revision": 1}])
            record.write(self.tmp / "batches", "case", "u", [{"target": "t", "qid": "b", "revision": 1}])
        self.store = self.tmp / "store"
        record.local_load(self.store, [self.tmp / "batches" / "opt_case__s.csv"])

    def test_a_replace_that_fails_leaves_the_stored_file_and_no_temp_file(self):
        before = (self.store / "case.parquet").read_bytes()
        with mock.patch("os.replace", side_effect=OSError("disk full")), self.assertRaises(OSError):
            record.local_load(self.store, [self.tmp / "batches" / "opt_case__u.csv"])
        self.assertEqual((self.store / "case.parquet").read_bytes(), before)
        self.assertEqual([f.name for f in self.store.iterdir() if f.name.startswith(".")], [])

    def test_a_merge_lands_whole(self):
        self.assertEqual(record.local_load(self.store, [self.tmp / "batches" / "opt_case__u.csv"]), ["case"])
        self.assertEqual(sorted(r["qid"] for r in record.parquet_rows(self.store / "case.parquet")), ["a", "b"])
        self.assertEqual(len(list(self.store.glob("*.parquet"))), len(record.SCHEMA))


if __name__ == "__main__":
    unittest.main()
