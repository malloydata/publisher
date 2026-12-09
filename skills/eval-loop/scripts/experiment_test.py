#!/usr/bin/env python3
"""Tests for experiment.py's package copy: what is linked and what is copied."""
import os
import pathlib
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent
                       / "eval-answer" / "scripts"))
import experiment  # noqa: E402


class Snapshot(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.src = self.root / "pkg"
        (self.src / "data").mkdir(parents=True)
        big = b"x" * (experiment.LINK_OVER_BYTES + 1)
        for name in ("orders.parquet", "local.duckdb", "local.duckdb.wal"):
            (self.src / "data" / name).write_bytes(big)
        (self.src / "model.malloy").write_text("source: s is duckdb.table('t')\n")
        experiment.snapshot(self.src, self.root / "copy")

    def same_file(self, name):
        return os.stat(self.src / "data" / name).st_ino == os.stat(self.root / "copy" / "data" / name).st_ino

    def test_large_data_is_hard_linked(self):
        self.assertTrue(self.same_file("orders.parquet"))

    def test_a_database_a_server_writes_is_copied_never_linked(self):
        # Linked, the experiment's server wrote into the user's database.
        self.assertFalse(self.same_file("local.duckdb"))
        self.assertFalse(self.same_file("local.duckdb.wal"))


if __name__ == "__main__":
    unittest.main()
