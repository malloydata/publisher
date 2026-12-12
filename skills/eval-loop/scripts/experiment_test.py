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


class Worktree(unittest.TestCase):
    def test_an_ignored_file_with_a_non_ascii_name_is_brought_along(self):
        import subprocess
        root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        repo = root / "repo"
        repo.mkdir()
        g = lambda *x: subprocess.run(["git", "-C", str(repo), *x], capture_output=True, check=True)  # noqa: E731
        g("init", "-q")
        g("config", "user.email", "t@example.com")
        g("config", "user.name", "t")
        (repo / ".gitignore").write_text("*.csv\n")
        (repo / "m.malloy").write_text("m\n")
        g("add", "-A")
        g("commit", "-qm", "base")
        (repo / "caf\u00e9.csv").write_text("a\n")
        pkg = experiment.worktree(repo, "HEAD", root / "wt")
        self.addCleanup(subprocess.run, ["git", "-C", str(repo), "worktree", "remove", "--force", str(root / "wt")],
                        capture_output=True)
        self.assertEqual((pkg / "caf\u00e9.csv").read_text(), "a\n")


if __name__ == "__main__":
    unittest.main()
