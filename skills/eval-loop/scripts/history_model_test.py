#!/usr/bin/env python3
"""Tests for history_model.py's SQL, run in the DuckDB CLI over rows
record.py writes. Most of the model's tests live in record_test.py, beside
the verbs that write the rows."""
import contextlib
import io
import re
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import history_model  # noqa: E402
import record  # noqa: E402


class CandidateStatus(unittest.TestCase):
    def test_a_reopened_candidates_last_activity_is_its_reopening(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        cid, wf = "t_2612040721_c1", "t_2612040721"
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(d, "candidate", cid, [{"candidate_id": cid, "workflow_run_id": wf,
                                                "target": "t", "kind": "quality", "title": "x"}])
            for i, (ev, day) in enumerate([("open", "01"), ("rejected", "02"), ("reopened", "03")]):
                record.write(d, "candidate_event", f"{cid}_{i}", [{
                    "candidate_id": cid, "workflow_run_id": wf, "target": "t",
                    "at": f"2026-12-{day}T09:00:00+00:00", "event": ev, "reason": ""}])
        parts = {t: [f"read_csv('{f}', all_varchar = true)" for f in sorted(d.glob(f"{record.PREFIX}{t}__*.csv"))]
                 for t in record.SCHEMA}
        body = history_model.sources(parts, "t")["candidate_status"]
        r = subprocess.run(["duckdb", "-csv", "-noheader", "-c",
                            f"select status, strftime(last_event_at::timestamptz at time zone 'UTC', '%d') "
                            f"from ({body})"], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        # It reads as open again, and was last active when it was reopened.
        self.assertEqual(r.stdout.strip(), "open,03")


class RetrievalPoints(unittest.TestCase):
    def test_a_try_measured_in_parts_names_every_part(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        base = {"target": "t", "workflow_run_id": "w1"}
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(d, "measurement", "m", [
                {**base, "run_id": rid, "kind": "quality", "role": "", "check_n": 1, "side": "a",
                 "started_at": "2026-12-01T00:00:00"} for rid in ("r_a2", "r_a1")])
            record.write(d, "answer", "a", [
                {**base, "run_id": rid, "qid": q, "attempt": 0, "outcome": "fail"}
                for rid, q in (("r_a1", "q1"), ("r_a1", "q2"), ("r_a2", "q3"))])
        parts = {t: [f"read_csv('{f}', all_varchar = true)" for f in sorted(d.glob(f"{record.PREFIX}{t}__*.csv"))]
                 for t in record.SCHEMA}
        body = history_model.sources(parts, "t")["retrieval_points"]
        r = subprocess.run(["duckdb", "-csv", "-noheader", "-c", f"select run_id, parts, run_ids from ({body})"],
                           capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout.strip(), 'r_a1,2,"r_a1,r_a2"')
        # Every view the app reads a point from selects it.
        text = history_model.build({}, "db", "t")
        block = text[text.index("source: retrieval_points is"):text.index("source: timings is")]
        selects = re.findall(r"view: (\w+) is \{.*?select:(.*?)order_by", block, re.S)
        self.assertEqual(sorted(v for v, _ in selects), ["by_target", "in_run", "trend"])
        for view, cols in selects:
            self.assertIn("run_ids", [c.strip() for c in cols.split(",")], view)


if __name__ == "__main__":
    unittest.main()
