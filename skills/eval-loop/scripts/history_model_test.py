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


def run_sql(d: pathlib.Path, part: str, select: str, target: str = "t") -> str:
    """`select` (with {x} for the part) over the rows record.py wrote in `d`, as CSV with no header."""
    parts = {t: [f"read_csv('{f}', all_varchar = true)" for f in sorted(d.glob(f"{record.PREFIX}{t}__*.csv"))]
             for t in record.SCHEMA}
    body = history_model.sources(parts, target)[part]
    r = subprocess.run(["duckdb", "-csv", "-noheader", "-c", select.replace("{x}", f"({body})")],
                       capture_output=True, text=True)
    if r.returncode:
        raise AssertionError(r.stderr)
    return r.stdout.strip()


def write(d: pathlib.Path, table: str, rows: list[dict]) -> None:
    with contextlib.redirect_stdout(io.StringIO()):
        for i, row in enumerate(rows):
            record.write(d, table, f"{table}_{i}", [{"target": "t", **row}])


def three_checks(d: pathlib.Path) -> None:
    """A run with a baseline check, a kept candidate's check and a rejected
    candidate's check, each of two tries over four questions (three working,
    one holdout), and the answers of each try."""
    wf = "t_2612100000"
    write(d, "candidate", [{"candidate_id": f"{wf}_c{n}", "workflow_run_id": wf, "kind": "quality",
                            "n": n, "title": f"edit {n}"} for n in (1, 2)])
    write(d, "candidate_event", [
        {"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "at": "2026-12-10T02:00:00+00:00", "event": "kept"},
        {"candidate_id": f"{wf}_c2", "workflow_run_id": wf, "at": "2026-12-10T04:00:00+00:00", "event": "rejected"}])
    # right answers per try: baseline 2 and 1, kept 4 and 3, rejected 1 and 1
    right = {1: (2, 1), 2: (4, 3), 3: (1, 1)}
    checks, splits, ms, answers = [], [], [], []
    for n, role, cid in ((1, "baseline", ""), (2, "candidate", f"{wf}_c1"), (3, "candidate", f"{wf}_c2")):
        a, b = right[n]
        checks.append({"workflow_run_id": wf, "check_n": n, "role": role, "candidate_id": cid, "verdict": "VALID",
                       "cases": 4, "passed_a": a, "passed_b": b, "at": f"2026-12-10T0{n}:30:00+00:00"})
        for side, k in (("a", a), ("b", b)):
            run = f"q-{wf}-{n}{side}"
            ms.append({"run_id": run, "workflow_run_id": wf, "kind": "quality", "role": role, "candidate_id": cid,
                       "check_n": n, "side": side, "selection": "all", "status": "complete",
                       "started_at": f"2026-12-10T0{n}:{'00' if side == 'a' else '10'}:00+00:00"})
            splits.append({"workflow_run_id": wf, "check_n": n, "side": side, "split": "all", "passed": k, "scored": 4})
            for i, q in enumerate(("q1", "q2", "q3", "q4")):
                outcome = "pass" if i < k else ("near" if i == k else "fail")
                answers.append({"run_id": run, "workflow_run_id": wf, "qid": q, "attempt": 0,
                                "split": "holdout" if q == "q4" else "dev", "outcome": outcome})
    write(d, "check", checks)
    write(d, "check_split", splits)
    write(d, "measurement", ms)
    write(d, "answer", answers)


def latency_run(d: pathlib.Path) -> None:
    """A latency run: a baseline replay (709 ms), a rejected candidate's
    replay (242 ms) and a kept candidate's replay (26 ms), one query each,
    the run's baseline linked to both candidates as `baseline`, as record.py
    links it."""
    wf = "t_2612100000"
    write(d, "candidate", [{"candidate_id": f"{wf}_c{n}", "workflow_run_id": wf, "kind": "latency", "n": n,
                            "title": f"edit {n}"} for n in (1, 2)])
    write(d, "candidate_event", [
        {"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "at": "2026-12-10T02:30:00+00:00", "event": "slower"},
        {"candidate_id": f"{wf}_c2", "workflow_run_id": wf, "at": "2026-12-10T03:30:00+00:00", "event": "confirmed"}])
    runs = ((f"l-{wf}-1", "baseline", "", 1, 709.0, "live"), (f"l-{wf}-2", "confirm", f"{wf}_c1", 2, 242.0, "database"),
            (f"l-{wf}-3", "confirm", f"{wf}_c2", 3, 26.0, "database"))
    write(d, "measurement", [{"run_id": r, "workflow_run_id": wf, "kind": "latency", "role": role, "candidate_id": cid,
                              "selection": "all", "status": "complete", "started_at": f"2026-12-10T0{h}:00:00+00:00"}
                             for r, role, cid, h, _, _ in runs])
    write(d, "timing", [{"run_id": r, "workflow_run_id": wf, "query_id": "q1", "median_ms": ms, "served_from": sf,
                         "times_run": 1} for r, _, _, _, ms, sf in runs])
    write(d, "candidate_run", [{"candidate_id": cid, "run_id": r, "workflow_run_id": wf, "role": role}
                               for r, role, cid, _, _, _ in runs[1:]]
          + [{"candidate_id": f"{wf}_c{n}", "run_id": runs[0][0], "workflow_run_id": wf, "role": "baseline"}
             for n in (1, 2)])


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


class ModelInUse(unittest.TestCase):
    """audit N-6 and N-8: after a kept change, the latest measurement of the
    model people use is the kept candidate's own check, not the baseline
    before it; a candidate that was not kept is never a point."""

    def setUp(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        self.d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.d)
        three_checks(self.d)

    def test_quality_points_count_a_kept_candidates_check(self):
        out = run_sql(self.d, "quality_points", "select check_n, passed from {x} where split = 'all' order by check_n")
        self.assertEqual(out.splitlines(), ["1,3", "2,7"])

    def test_the_latest_retrieval_point_is_the_kept_candidates_try(self):
        out = run_sql(self.d, "retrieval_points", "select run_id from {x} where is_latest")
        self.assertEqual(out, "q-t_2612100000-2b")


class OptionChosen(unittest.TestCase):
    def test_an_option_two_candidates_chose_is_one_row_named_by_the_kept_one(self):
        """audit N-9: two candidates on one option doubled the option and every forecast row under it."""
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        wf, sim = "t_2612100000", "sim-1"
        write(d, "option", [{"workflow_run_id": wf, "simulation_id": sim, "option": o} for o in ("baseline", "fastest")])
        write(d, "option_query", [{"workflow_run_id": wf, "simulation_id": sim, "option": "fastest", "query_id": q}
                                  for q in ("a", "b")])
        write(d, "candidate", [{"candidate_id": f"{wf}_c{n}", "workflow_run_id": wf, "kind": "latency", "n": n,
                                "option_id": "fastest", "simulation_id": sim, "title": f"edit {n}"} for n in (1, 2)])
        write(d, "candidate_event", [
            {"candidate_id": f"{wf}_c2", "workflow_run_id": wf, "at": "2026-12-10T02:00:00+00:00", "event": "confirmed"},
            {"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "at": "2026-12-10T03:00:00+00:00", "event": "slower"}])
        out = run_sql(d, "option_chosen", "select option, chosen, candidate_id, candidates from {x} order by option")
        self.assertEqual(out.splitlines(), ["baseline,false,NULL,0", f"fastest,true,{wf}_c2,2"])
        self.assertEqual(run_sql(d, "option_rows", "select count(*) from {x}"), "2")


class LatencyBase(unittest.TestCase):
    def test_a_runs_own_baseline_replay_is_a_same_run_base(self):
        """audit N-14: the run's baseline replay, minutes before the confirm on the same server, read as a
        baseline from another server session, because candidate_run links it to the candidates."""
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        latency_run(d)
        out = run_sql(d, "candidate_status", "select candidate_id, baseline_basis, side_baseline_run_id from {x} "
                                             "order by candidate_id")
        wf = "t_2612100000"
        self.assertEqual(out.splitlines(), [f"{wf}_c1,same_run,l-{wf}-1", f"{wf}_c2,same_run,l-{wf}-1"])
        out = run_sql(d, "query_pairs", "select distinct base_kind from {x}")
        self.assertEqual(out, "same_run")


if __name__ == "__main__":
    unittest.main()
