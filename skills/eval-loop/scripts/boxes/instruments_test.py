"""Each instrument declares itself once, and box.py runs a box through that declaration alone."""
import contextlib
import io
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import fixtures, instruments, measure_search, pin
from boxes.store import Store

import box as box_cli  # noqa: E402


class Registry(unittest.TestCase):
    def test_each_instrument_is_its_score_modules_declaration(self):
        import importlib
        for n in instruments.NAMES:
            spec, mod = instruments.get(n), importlib.import_module(f"boxes.score_{n}")
            self.assertEqual((spec.name, list(spec.statuses)), (n, mod.STATUSES))
        self.assertEqual(instruments.measuring(), ["search", "answer", "replay"])
        self.assertEqual([instruments.get(n).loop for n in instruments.NAMES],
                         ["quality", "quality", "latency", "latency"])
        with self.assertRaises(SystemExit) as e:
            instruments.get("vibes")
        self.assertEqual(str(e.exception), "Refused: no instrument 'vibes'. Fix: one of search, answer, replay, "
                                           "simulation.")

    def test_box_py_scores_one_measurement_two_ways_and_compares_them(self):
        with tempfile.TemporaryDirectory() as t:
            root = pathlib.Path(t)
            set_dir = fixtures.write_set(root)
            rec = root / "record"
            st = Store(rec, "p")
            w = pin.workload(set_dir)
            m = measure_search.measure(w.items, fixtures.SUBJECT, w.id, fixtures.send)
            st.write_workload(w)
            st.write_subject(fixtures.SUBJECT)
            st.write_measurement(m, fixtures.SUBJECT, w)

            def box(*args):
                out = io.StringIO()
                with contextlib.redirect_stdout(out):
                    code = box_cli.main([args[0], "--record", str(rec), *args[1:]])
                return code, out.getvalue()
            _, a = box("score", "--set", str(set_dir), "--measurement", m.id)
            _, b = box("score", "--set", str(set_dir), "--measurement", m.id, "--credits", "exact")
            self.assertTrue(a.startswith("scored sc-") and a.endswith(": exact recall 0.500; ready 1, shaky 0, "
                                                                     "miss 1, undecided 2 of 4\n"), a)
            sa, sb = a.split()[1].rstrip(":"), b.split()[1].rstrip(":")
            self.assertNotEqual(sa, sb)
            code, said = box("compare", "--base", sa, "--candidate", sb)
            self.assertEqual(code, 0)
            self.assertTrue(said.endswith(": exact recall 0.500 -> 0.500; gained 0, lost 0\n"), said)


if __name__ == "__main__":
    unittest.main()
