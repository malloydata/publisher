"""record.local_load: one batch copied into the local store.

The history model reads every `<table>/*.csv` in the store, so a batch must
appear whole or not at all. (Other local-store tests are in record_test.py.)
"""
import contextlib
import io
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
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(self.tmp / "batches", "case", "s", [{"target": "t", "qid": "a", "revision": 1}])
        self.src = self.tmp / "batches" / "opt_case__s.csv"
        self.store = self.tmp / "store"

    def test_a_copy_that_fails_part_way_leaves_no_batch_behind(self):
        def half(src, dst):
            pathlib.Path(dst).write_text(pathlib.Path(src).read_text()[:10])
            raise OSError("disk full")
        with mock.patch("shutil.copyfile", half), self.assertRaises(OSError):
            record.local_load(self.store, self.src)
        self.assertEqual([f.name for f in (self.store / "case").iterdir()], [f"{0:016d}__empty.csv"])

    def test_a_copy_lands_whole_under_its_ordered_name(self):
        name = record.local_load(self.store, self.src)
        self.assertEqual((self.store / name).read_text(), self.src.read_text())
        self.assertEqual(len(list((self.store / "case").iterdir())), 2)


if __name__ == "__main__":
    unittest.main()
