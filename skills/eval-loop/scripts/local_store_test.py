"""record.local_load: batches merged into the local store's Parquet files.

The history model reads each `<table>.parquet` in the store while R writes it,
so a file must be replaced whole or not at all. (Other local-store tests are in
record_test.py, PushTest.) Needs DuckDB, as the writer does.
"""
import contextlib
import datetime
import io
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import record  # noqa: E402
import record_io  # noqa: E402
import record_schema  # noqa: E402
import refusals  # noqa: E402


class LocalLoad(unittest.TestCase):
    def setUp(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI: the local store is Parquet")
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.tmp / "batches", "case", "s", [{"target": "t", "qid": "a", "revision": 1}])
            record_io.write(self.tmp / "batches", "case", "u", [{"target": "t", "qid": "b", "revision": 1}])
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
        self.assertEqual(sorted(r["qid"] for r in record_io.parquet_rows(self.store / "case.parquet")), ["a", "b"])
        self.assertEqual(len(list(self.store.glob("*.parquet"))), len(record_schema.SCHEMA))


# One writer of a store: it merges its own batch, and takes its time between reading the stored file and
# replacing it, as a large merge does. Two of these at once overwrote each other before the store had a lock.
WRITER = """
import os, pathlib, sys, time
sys.path.insert(0, sys.argv[1])
import record
replace = os.replace
def slow(src, dst):
    if str(dst).endswith(".parquet"):
        time.sleep(1.0)
    replace(src, dst)
os.replace = slow
record.local_load(pathlib.Path(sys.argv[2]), [pathlib.Path(sys.argv[3])])
"""


class StoreLock(unittest.TestCase):
    """The local store is read, merged and replaced, so its writers take a lock: R push and R flush of two
    conductors, or of two runs, write one store."""

    def setUp(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI: the local store is Parquet")
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.store = self.tmp / "store"
        with contextlib.redirect_stdout(io.StringIO()):
            for q in "abc":
                record_io.write(self.tmp / q, "case", q, [{"target": "t", "qid": q, "revision": 1}])
        self.err = io.StringIO()

    def batch(self, q: str) -> pathlib.Path:
        return self.tmp / q / f"opt_case__{q}.csv"

    def load(self, q: str):
        with contextlib.redirect_stderr(self.err):
            return record.local_load(self.store, [self.batch(q)])

    def stored(self) -> list[str]:
        return sorted(r["qid"] for r in record_io.parquet_rows(self.store / "case.parquet"))

    def lock(self, **body) -> None:
        self.store.mkdir(parents=True, exist_ok=True)
        (self.store / record.STORE_LOCK).write_text(json.dumps(
            {"holder": "another writer", "store": str(self.store), "at": record_io.now(), **body}))

    def test_two_writers_at_once_both_land(self):
        """The reviewer's case: two simultaneous local record pushes, and both writers' rows are retained."""
        self.load("a")
        here = str(pathlib.Path(__file__).resolve().parent)
        writers = [subprocess.Popen([sys.executable, "-c", WRITER, here, str(self.store), str(self.batch(q))],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True) for q in "bc"]
        for w in writers:
            _, err = w.communicate(timeout=120)
            self.assertEqual(w.returncode, 0, err)
        self.assertEqual(self.stored(), ["a", "b", "c"])
        self.assertFalse((self.store / record.STORE_LOCK).exists())  # given back

    def test_a_crashed_writers_lock_is_taken_over_and_said(self):
        gone = subprocess.Popen([sys.executable, "-c", "pass"])
        gone.wait()
        import socket
        self.lock(host=socket.gethostname(), pid=gone.pid)  # its writer died holding it, a moment ago
        self.assertEqual(self.load("a"), ["case"])
        self.assertEqual(self.stored(), ["a"])
        self.assertIn("took over the store's lock of another writer", self.err.getvalue())
        self.assertIn("is not running", self.err.getvalue())
        self.assertFalse((self.store / record.STORE_LOCK).exists())

    def test_a_lock_older_than_the_limit_is_taken_over_whoever_held_it(self):
        old = (record_io.utcnow() - datetime.timedelta(seconds=record.STORE_LOCK_TTL_S + 5)).isoformat(timespec="seconds")
        self.lock(host="another-machine", pid=1, at=old)
        self.assertEqual(self.load("a"), ["case"])
        self.assertIn("took over the store's lock of another writer", self.err.getvalue())
        self.assertEqual(self.stored(), ["a"])

    def test_a_live_writer_is_waited_for_and_then_refused_with_its_name(self):
        import socket
        self.lock(host=socket.gethostname(), pid=os.getpid())  # alive: this process
        with mock.patch.object(record, "STORE_LOCK_WAIT_S", 0.5):
            started = time.monotonic()
            with self.assertRaises(refusals.Refused) as e:
                self.load("a")
        self.assertGreaterEqual(time.monotonic() - started, 0.5)
        self.assertIn("another writer holds the lock of the local store", str(e.exception))
        self.assertIn("Fix:", str(e.exception))
        self.assertFalse((self.store / "case.parquet").exists())  # nothing was written
        # The lock is still its holder's, and the same load goes through once it is given back.
        self.assertEqual(json.loads((self.store / record.STORE_LOCK).read_text())["holder"], "another writer")
        (self.store / record.STORE_LOCK).unlink()
        self.assertEqual(self.load("a"), ["case"])

    def test_a_push_that_cannot_get_the_lock_marks_nothing_loaded(self):
        import socket
        out, set_dir = self.tmp / "a", self.tmp / "set"
        set_dir.mkdir()
        (set_dir / "eval.toml").write_text(f'[storage]\nkind = "local"\ndir = "{self.store}"\n')
        self.lock(host=socket.gethostname(), pid=os.getpid())
        argv = ["push", "--out", str(out), "--set", str(set_dir)]
        with mock.patch.object(record, "STORE_LOCK_WAIT_S", 0.2), contextlib.redirect_stderr(self.err), \
                contextlib.redirect_stdout(io.StringIO()), self.assertRaises(refusals.Refused):
            record.main(argv)
        self.assertFalse((out / ".loaded").exists())
        (self.store / record.STORE_LOCK).unlink()
        with contextlib.redirect_stderr(self.err), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(record.main(argv), 0)
        self.assertEqual(self.stored(), ["a"])


class OlderStore(unittest.TestCase):
    """A local store written before a column was added to a table: a push into it adds the column, empty on
    the rows it held, and says so. It failed with a DuckDB binder error, and nothing could be stored."""
    ADDED = ("signoff_by", "signoff_turned_on_by", "start_tree", "budget_usd", "conductor")

    def setUp(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI: the local store is Parquet")
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.store, self.out, self.set = self.tmp / "store", self.tmp / "out", self.tmp / "set"
        self.store.mkdir()
        self.set.mkdir()
        (self.set / "eval.toml").write_text(f'[storage]\nkind = "local"\ndir = "{self.store}"\n')
        # The store as an older R wrote it: every table of today, the workflow table without the new columns.
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            record.local_load(self.store, [])
        old = [c for c in record_schema.columns("workflow") if c not in self.ADDED]
        cast = {"started_at": "timestamp", "harness_dirty": "boolean"}
        cols = ", ".join(f"'w0'::varchar as \"{c}\"" if c in ("key", "workflow_run_id") else
                         f"null::{cast.get(c, 'varchar')} as \"{c}\"" for c in old)
        record_io.duckdb(f"copy (select {cols}) to {record_io.sql_text(self.store / 'workflow.parquet')} (format parquet);")
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.out, "workflow", "w1", [{"workflow_run_id": "w1", "target": "t", "origin": "local",
                                                       "started_at": record_io.now(), "signoff_by": "person"}])

    def test_r_push_adds_the_columns_the_store_lacks_and_says_which(self):
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            rc = record.main(["push", "--out", str(self.out), "--set", str(self.set)])
        self.assertEqual(rc, 0, err.getvalue())
        rows = {r["workflow_run_id"]: r for r in record_io.parquet_rows(self.store / "workflow.parquet")}
        self.assertEqual(list(rows["w0"]), record_schema.columns("workflow"))
        self.assertEqual((rows["w0"]["signoff_by"], rows["w1"]["signoff_by"]), ("", "person"))
        self.assertIn("the stored table workflow was written before these columns existed: "
                      + ", ".join(self.ADDED), err.getvalue())
        self.assertIn("They are added, empty on the rows it held", err.getvalue())
        self.assertTrue((self.out / ".loaded").read_text().strip())
        # The next push finds every column: nothing more to say.
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.out, "workflow", "w2", [{"workflow_run_id": "w2", "target": "t", "origin": "local"}])
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(record.main(["push", "--out", str(self.out), "--set", str(self.set)]), 0)
        self.assertNotIn("written before these columns existed", err.getvalue())
        self.assertEqual(len(record_io.parquet_rows(self.store / "workflow.parquet")), 3)


if __name__ == "__main__":
    unittest.main()
