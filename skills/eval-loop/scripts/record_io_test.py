"""record_io.read_rows: a repeat read is cheap, and never returns a row the files no longer hold.

  cd skills/eval-loop/scripts && python3 -m unittest record_io_test
"""
import contextlib
import copy
import csv
import io
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.dont_write_bytecode = True
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import record_io  # noqa: E402


class ReadRowsTest(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.d = pathlib.Path(d.name)

    def write(self, batch, reason, event="open"):
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.d, "candidate_event", batch,
                            [{"candidate_id": batch, "event": event, "workflow_run_id": "w", "reason": reason}])

    def reasons(self):
        return [r["reason"] for r in record_io.read_rows(self.d, "candidate_event")]

    def test_a_rewrite_of_the_same_size_at_the_same_time_is_read(self):
        # The file's change time, size and inode are all what they were: only its bytes say it changed.
        self.write("c1", "one")
        (f,) = self.d.glob("*.csv")
        was = f.stat()
        self.assertEqual(self.reasons(), ["one"])
        text = f.read_text()
        with f.open("r+", newline="") as fh:
            fh.write(text.replace("one", "two"))
        os.utime(f, ns=(was.st_atime_ns, was.st_mtime_ns))
        now = f.stat()
        self.assertEqual((now.st_mtime_ns, now.st_size, now.st_ino), (was.st_mtime_ns, was.st_size, was.st_ino))
        self.assertEqual(self.reasons(), ["two"])

    def test_what_another_process_writes_and_deletes_is_read(self):
        self.write("c1", "one")
        self.assertEqual(self.reasons(), ["one"])
        code = ("import pathlib, sys, record_io\n"
                "for b, why in (('c1', 'two'), ('c2', 'new')):\n"
                "    record_io.write(pathlib.Path(sys.argv[1]), 'candidate_event', b,\n"
                "                    [{'candidate_id': b, 'event': 'open', 'workflow_run_id': 'w', 'reason': why}])\n")
        subprocess.run([sys.executable, "-c", code, str(self.d)], cwd=HERE, check=True, capture_output=True)
        self.assertEqual(self.reasons(), ["two", "new"])
        next(self.d.glob("*c1.csv")).unlink()
        self.assertEqual(self.reasons(), ["new"])

    def test_a_caller_that_changes_its_rows_changes_no_one_else_s(self):
        self.write("c1", "one")
        for table in ("candidate_event", "workflow_event"):  # a kind, and the stored table that holds it
            want = copy.deepcopy(record_io.read_rows(self.d, table))
            got = record_io.read_rows(self.d, table)
            got[0]["reason"] = "changed"
            got[0].pop("event")
            got.append({})
            self.assertEqual(record_io.read_rows(self.d, table), want)

    def test_an_unchanged_file_is_parsed_once(self):
        self.write("c1", "one")
        with mock.patch.object(csv, "DictReader", wraps=csv.DictReader) as parse:
            for _ in range(3):
                self.assertEqual(self.reasons(), ["one"])
            self.assertEqual(record_io.read_rows(self.d, "candidate_event", event="dropped"), [])
        self.assertEqual(parse.call_count, 1)

    def test_a_store_s_file_written_while_it_is_read_is_read_again(self):
        # DuckDB opens the file after its bytes were read here. The first read's rows are kept under neither content.
        f = self.d / "workflow_event.parquet"
        f.write_bytes(b"old")

        def parquet_rows(path):
            f.write_bytes(b"new")
            return [{"key": path.read_bytes().decode()}]
        with mock.patch.object(record_io, "parquet_rows", side_effect=parquet_rows) as parse:
            for _ in range(3):
                self.assertEqual(record_io.read_rows(self.d, "workflow_event"), [{"key": "new"}])
        self.assertEqual(parse.call_count, 2)

    def test_an_older_record_is_refused_on_every_read(self):
        (self.d / "opt_step__w_1.csv").write_text("key\nw\n")
        for _ in range(2):
            with self.assertRaises(record_io.OlderRecord):
                record_io.read_rows(self.d, "workflow")


if __name__ == "__main__":
    unittest.main()
