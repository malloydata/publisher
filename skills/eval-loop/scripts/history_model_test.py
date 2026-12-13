#!/usr/bin/env python3
"""Tests for history_model.py's SQL, run in the DuckDB CLI over rows
record.py writes. Most of the model's tests live in record_test.py, beside
the verbs that write the rows."""
import contextlib
import csv
import io
import json
import re
import pathlib
import shutil
import subprocess
import sys
import tempfile
import types
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import history_model  # noqa: E402
import record  # noqa: E402


def run_sql(d: pathlib.Path, part: str, select: str, target: str = "t") -> str:
    """`select` (with {x} for the part) over the rows record.py wrote in `d`, as CSV with no header."""
    write_confirms(d)
    parts = {t: [f"read_csv('{f}', all_varchar = true)" for f in sorted(d.glob(f"{record.PREFIX}{t}__*.csv"))]
             for t in record.SCHEMA}
    if not shutil.which("duckdb"):
        raise unittest.SkipTest("no DuckDB CLI")
    body = history_model.sources(parts, target)[part]
    r = subprocess.run(["duckdb", "-csv", "-noheader", "-c", select.replace("{x}", f"({body})")],
                       capture_output=True, text=True)
    if r.returncode:
        raise AssertionError(r.stderr)
    return r.stdout.strip()


# The Measurement each answer run's answers, or each replay's timings, became
# (write_answers, write_timings), by (folder, run).
ANSWER_RUNS: dict[tuple, dict] = {}
# Check-shaped fixture rows each test folder was given, by table (write_checks).
OLD_CHECKS: dict[pathlib.Path, dict[str, list[dict]]] = {}
# A replay's timing and timing_call rows written so far, by (folder, run).
REPLAY_ROWS: dict[tuple, dict] = {}


def write_timings(d: pathlib.Path, table: str, rows: list[dict]) -> None:
    """Timings or calls, given in the columns the timing and timing_call
    tables had, as each replay's Measurement (convert_record.replay_values,
    the one map from that shape), with the run's measurement row naming it.
    A replay's items are written again with every row given for it so far."""
    import convert_record
    for r in rows:
        r = {k: "" if v is None else str(v).lower() if isinstance(v, bool) else str(v)
             for k, v in {"target": "t", **r}.items()}
        REPLAY_ROWS.setdefault((d, r["run_id"]), {"timing": [], "timing_call": []})[table].append(r)
    for run in {r["run_id"] for r in rows}:
        got = REPLAY_ROWS[(d, run)]
        for f in d.glob(f"{record.PREFIX}measurement_item__{run}.csv"):
            f.unlink()
        files = [f for f in d.glob(f"{record.PREFIX}measurement__*.csv")
                 if any(x["run_id"] == run for x in csv.DictReader(f.open()))]
        first = (got["timing"] or got["timing_call"])[0]
        m = next((x for f in files for x in csv.DictReader(f.open()) if x["run_id"] == run),
                 {"run_id": run, "target": first["target"], "workflow_run_id": first.get("workflow_run_id", ""),
                  "kind": "latency"})
        made = convert_record.replay_values(run, got["timing"], got["timing_call"], m)
        ANSWER_RUNS[(d, run)] = {"measurement_id": made.pop("_measurement_id")[0]["id"], "instrument": "replay"}
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(d, "measurement_item", run, made["measurement_item"])
        for f in files:
            kept = list(csv.DictReader(f.open()))
            record.write_csv(f, record.columns("measurement"), [
                {**x, **ANSWER_RUNS[(d, run)]} if x["run_id"] == run else x for x in kept])
        if not files:
            write(d, "measurement", [{k: m[k] for k in ("run_id", "workflow_run_id", "kind", "target")}])


def write_confirms(d: pathlib.Path) -> None:
    """Each confirm replay in the folder's rows that has no stored Comparison,
    with its Comparison and the Decision its recorded outcome holds, as the
    converter makes them for an old record (convert_record.old_confirms, the
    one map from that shape). Written again on every call over its own files
    (`fx_cf_`), so timings written later are compared too."""
    import convert_record
    for f in d.glob(f"{record.PREFIX}*__fx_cf_*.csv"):
        f.unlink()

    def rows(t: str) -> list[dict]:
        return [r for f in sorted(d.glob(f"{record.PREFIX}{t}__*.csv")) for r in csv.DictReader(f.open())]
    replays = {r["run_id"]: r for r in rows("measurement") if r.get("instrument") == "replay"}
    events: dict[str, list[dict]] = {}
    for r in rows("measurement_item"):
        if r.get("run_id") in replays:
            events.setdefault(r["run_id"], []).append(json.loads(r["event_json"]))
    compared = {r.get("candidate_run_id") for r in rows("comparison")}
    with contextlib.redirect_stdout(io.StringIO()):
        for r, made in convert_record.old_confirms(rows("candidate_run"), replays, events, compared,
                                                   rows("candidate_event")):
            for t, got in made.items():
                record.write(d, t, f"fx_cf_{r['run_id']}", got)


def write(d: pathlib.Path, table: str, rows: list[dict]) -> None:
    """Each row as a batch of its own, named so a later call never replaces an
    earlier one. Answer rows are written as the values that hold them now
    (write_answers)."""
    if table == "answer":
        return write_answers(d, rows)
    if table in ("timing", "timing_call"):
        return write_timings(d, table, rows)
    if table in ("check", "check_run", "check_split", "flip"):
        return write_checks(d, table, rows)
    if table == "measurement":
        rows = [{**r, **ANSWER_RUNS.get((d, r.get("run_id")), {})} for r in rows]
    with contextlib.redirect_stdout(io.StringIO()):
        for row in rows:
            n = len(list(d.glob(f"{record.PREFIX}{table}__*.csv")))
            record.write(d, table, f"{table}_{n}", [{"target": "t", **row}])


def write_checks(d: pathlib.Path, table: str, rows: list[dict]) -> None:
    """Checks, given in the columns the check, check_run, check_split and flip
    tables had, as the stored Check of each and the flip Findings
    (convert_record.check_values and flip_value, the one map from that shape).
    A check's runs and splits may come in later calls, so each Check is written
    again over its own file."""
    import convert_record
    text = [{k: "" if v is None else str(v) for k, v in {"target": "t", **r}.items()} for r in rows]
    from boxes import store
    if table == "flip":
        found = [convert_record.flip_value(r) for r in text]
        write(d, "finding", found)
        return write(d, "finding_item", [{"finding_id": f["finding_id"], "workflow_run_id": f["workflow_run_id"], "target": f["target"],
                                          "qid": i["qid"], "seq": 1, **{c: i.get(c) for c in store.FLIP_ITEM}}
                                         for f in found for i in json.loads(f["items_json"])])
    got = OLD_CHECKS.setdefault(d, {})
    got.setdefault(table, []).extend(text)
    same = lambda r, k: (r.get("workflow_run_id"), str(r.get("check_n"))) == (k.get("workflow_run_id"), str(k.get("check_n")))  # noqa: E731
    for k in got.get("check", []):
        row = record.check_row("check", convert_record.check_values(
            k, [r for r in got.get("check_run", []) if same(r, k)], [r for r in got.get("check_split", []) if same(r, k)]))
        name = f"fx_{k.get('workflow_run_id')}_{k.get('check_n')}"
        record.write_csv(d / f"{record.PREFIX}check__{name}.csv", record.columns("check"), [row])
        held = types.SimpleNamespace(runs=json.loads(row["runs_json"] or "{}"), splits=json.loads(row["splits_json"] or "{}"))
        names = {"workflow_run_id": k.get("workflow_run_id"), "check_n": k.get("check_n")}
        for t, made in (("check_try_run", store.try_runs(held, names, k.get("target") or "")),
                        ("check_try_split", store.try_splits(held, names, k.get("target") or ""))):
            record.write_csv(d / f"{record.PREFIX}{t}__{name}.csv", record.columns(t),
                             [record.check_row(t, r) for r in made])


def write_answers(d: pathlib.Path, rows: list[dict]) -> None:
    """Answers, given in the columns the answer table had, as each run's
    Measurement and Scorecard (convert_record.answer_values, the one map
    from that shape), with the run's measurement row naming the Measurement."""
    import convert_record
    runs: dict[str, list[dict]] = {}
    for r in rows:
        runs.setdefault(r["run_id"], []).append({k: "" if v is None else str(v).lower() if isinstance(v, bool)
                                                 else str(v) for k, v in {"target": "t", **r}.items()})
    for run, answers in runs.items():
        files = [f for f in d.glob(f"{record.PREFIX}measurement__*.csv")
                 if any(x["run_id"] == run for x in csv.DictReader(f.open()))]
        m = next((x for f in files for x in csv.DictReader(f.open()) if x["run_id"] == run),
                 {"run_id": run, "target": "t", "workflow_run_id": answers[0].get("workflow_run_id", ""),
                  "kind": "quality"})
        made = convert_record.answer_values(run, answers, [], m)
        ANSWER_RUNS[(d, run)] = {"measurement_id": made.pop("_measurement_id")[0]["id"], "instrument": "answer"}
        for t, got in made.items():
            write(d, t, got)
        for f in files:
            kept = list(csv.DictReader(f.open()))
            record.write_csv(f, record.columns("measurement"), [
                {**x, **ANSWER_RUNS[(d, run)]} if x["run_id"] == run else x for x in kept])
        if not files:
            write(d, "measurement", [{k: m[k] for k in ("run_id", "workflow_run_id", "kind")}])


def three_checks(d: pathlib.Path) -> None:
    """A run with a baseline check, a kept candidate's check and a rejected
    candidate's check, each of two tries over four questions (three working,
    one holdout), and the answers of each try."""
    wf = "t_2612100000"
    write(d, "candidate", [{"candidate_id": f"{wf}_c{n}", "workflow_run_id": wf, "kind": "quality",
                            "n": n, "title": f"edit {n}"} for n in (1, 2)])
    write(d, "candidate_event", [
        {"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "at": "2026-12-10T02:00:00+00:00", "event": "kept"},
        {"candidate_id": f"{wf}_c2", "workflow_run_id": wf, "at": "2026-12-10T04:00:00+00:00", "event": "dropped"}])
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
        {"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "at": "2026-12-10T02:30:00+00:00", "event": "dropped", "reason": "slower"},
        {"candidate_id": f"{wf}_c2", "workflow_run_id": wf, "at": "2026-12-10T03:30:00+00:00", "event": "kept"}])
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
            for i, (ev, day) in enumerate([("open", "01"), ("dropped", "02"), ("reopened", "03")]):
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
            write_answers(d, [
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

    def test_search_counts_every_answer_with_a_verdict(self):
        """Whether search delivered does not depend on the verdict: a near match
        and an unsure answer are in the search totals, in groups of their own."""
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        write(d, "measurement", [{"run_id": "r", "workflow_run_id": "w1", "kind": "quality", "role": "",
                                  "started_at": "2026-12-01T00:00:00"}])
        rows = (("q1", "pass", "complete", 2, 2), ("q2", "fail", "short", 2, 1), ("q3", "near", "short", 3, 2),
                ("q4", "unsure", "complete", 1, 1), ("q5", "near", "not_checkable", None, None),
                ("q6", "none", "complete", 2, 2), ("q7", "not_counted", "short", 2, 0))
        write(d, "answer", [{"run_id": "r", "qid": q, "attempt": 0, "outcome": o, "retrieval": s,
                             "retrieval_needed": n, "retrieval_found": f} for q, o, s, n, f in rows])
        out = run_sql(d, "retrieval_points", "select found_right, found_wrong, found_neither, missed_right, missed_wrong,"
                      " missed_neither, checked, found, not_checkable, not_scored, entities_found, entities_needed from {x}")
        self.assertEqual(out, "1,0,1,0,1,1,4,2,1,2,6,8")
        out = run_sql(d, "answer_retrieval", "select string_agg(retrieval_group, ' ' order by qid) from {x}")
        self.assertEqual(out, "found_right missed_wrong missed_neither found_neither not_checkable not_scored not_scored")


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

    def test_recently_asked_and_stability_read_the_model_in_use(self):
        """plan C4: recently-asked dropped every candidate's check, kept ones too; stability read baselines only."""
        out = run_sql(self.d, "recently_asked", "select check_n, in_use from {x} order by check_n")
        self.assertEqual(out.splitlines(), ["1,true", "2,true", "3,false"])
        # The kept candidate's check is the latest of the model in use: its two tries on q1 passed.
        write(self.d, "measurement", [{"run_id": r, "workflow_run_id": "t_2612100000", "kind": "quality", "role": role,
                                       "candidate_id": c, "content_hash": h, "status": "complete",
                                       "started_at": f"2026-12-10T0{n}:00:00+00:00"}
                                      for r, role, c, h, n in (("s1", "baseline", "", "h0", 5),
                                                               ("s2", "candidate", "t_2612100000_c1", "h1", 6),
                                                               ("s3", "candidate", "t_2612100000_c2", "h2", 7))])
        write(self.d, "answer", [{"run_id": r, "qid": "q9", "attempt": 0, "outcome": o}
                                 for r, o in (("s1", "fail"), ("s2", "pass"), ("s3", "fail"))])
        out = run_sql(self.d, "question_stability", "select model_key, runs, stability from {x} where qid = 'q9'")
        self.assertEqual(out, "h1,1,always_pass")

    def test_the_latest_retrieval_point_is_the_kept_candidates_try(self):
        out = run_sql(self.d, "retrieval_points", "select run_id from {x} where is_latest")
        self.assertEqual(out, "q-t_2612100000-2b")


class Voided(unittest.TestCase):
    """plan B5: a voided measurement counts in no number, and a voided step says so with its reason."""

    def setUp(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        self.d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.d)

    def test_a_voided_measurement_is_left_out_of_every_number_but_its_own_page(self):
        three_checks(self.d)
        wf = "t_2612100000"
        write(self.d, "measurement_void", [{"run_id": f"q-{wf}-2b", "workflow_run_id": wf, "by": "a person",
                                            "at": "2026-12-10T05:00:00+00:00", "why": "ran on the wrong model"}])
        write(self.d, "case", [{"qid": q, "revision": 1, "question": q} for q in ("q1", "q2", "q3", "q4")])
        write(self.d, "check_run", [{"workflow_run_id": wf, "check_n": n, "side": sd, "position": 0,
                                     "run_id": f"q-{wf}-{n}{sd}"} for n in (1, 2, 3) for sd in "ab"])
        self.assertNotIn(f"q-{wf}-2b", run_sql(self.d, "quality_tries", "select string_agg(run_id, ',') from {x}"))
        # 6 tries of 4 questions, less the voided try's 4, less the one near
        # match in each of the 4 tries that count (a near match is neither)
        self.assertEqual(run_sql(self.d, "question_status", "select sum(answers_scored) from {x}"), "16")
        # its check counts in no point of the trend; the kept change's check was the latest
        self.assertEqual(run_sql(self.d, "quality_points", "select check_n from {x} where split = 'all'"), "1")
        self.assertEqual(run_sql(self.d, "measurement_totals", f"select label, voided, void_why from {{x}} "
                                                               f"where run_id = 'q-{wf}-2b'"),
                         '"with Quality change 1 · try 2 of 2 · voided",true,ran on the wrong model')

    def test_a_voided_step_reads_voided_with_its_reason(self):
        wf = "t_2612100000"
        write(self.d, "step", [{"workflow_run_id": wf, "seq": 3, "event": e, "status": st, "why": why, "task": "measure-quality",
                                "command": True, "at": f"2026-12-10T0{i}:00:00+00:00"}
                               for i, (e, st, why) in enumerate((("started", "", ""), ("ended", "done", ""),
                                                                 ("voided", "", "redone under a new label")))])
        self.assertEqual(run_sql(self.d, "steps_labelled", "select status, status_label, reason_label from {x}"),
                         "voided,\"voided, not counted\",redone under a new label")


class AnswerWords(unittest.TestCase):
    def test_an_answer_the_judges_disagreed_on_is_no_near_match(self):
        """plan C5: needs_human was folded into "near match"."""
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        # q3: the votes agreed but were not sure, which is no disagreement; q4: one vote, so neither is said.
        write(d, "answer", [{"run_id": "r", "qid": q, "attempt": 0, "verdict": v, "outcome": o, "judge_agree": g}
                            for q, v, o, g in (("q1", "needs_human", "unsure", "false"), ("q2", "near_match", "near", ""),
                                               ("q3", "needs_human", "unsure", "true"),
                                               ("q4", "needs_human", "unsure", ""))])
        self.assertEqual(run_sql(d, "answer_detail", "select outcome from {x} order by qid").splitlines(),
                         ["judges disagreed", "near match", "judges not sure", "left for a person"])

    def test_the_outcomes_written_since_read_the_same(self):
        """`unsure` is stored for needs_human now, and `not_counted` for a golden the judge says is wrong."""
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        write(d, "answer", [{"run_id": "r", "qid": q, "attempt": 0, "verdict": v, "outcome": o, "judge_agree": "true"}
                            for q, v, o in (("q1", "needs_human", "unsure"), ("q2", "match", "not_counted"))])
        self.assertEqual(run_sql(d, "answer_detail", "select outcome from {x} order by qid").splitlines(),
                         ["judges not sure", "not counted: key judged wrong"])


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
            {"candidate_id": f"{wf}_c2", "workflow_run_id": wf, "at": "2026-12-10T02:00:00+00:00", "event": "kept"},
            {"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "at": "2026-12-10T03:00:00+00:00", "event": "dropped", "reason": "slower"}])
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

    def test_a_candidate_carries_the_noise_allowance_its_confirm_replay_used(self):
        """plan D1: the app assumed the default band and floor for every replay."""
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        latency_run(d)
        wf = "t_2612100000"
        write(d, "measurement", [{"run_id": f"l-{wf}-3", "workflow_run_id": wf, "kind": "latency", "role": "confirm",
                                  "candidate_id": f"{wf}_c2", "selection": "all", "status": "complete",
                                  "started_at": "2026-12-10T03:00:00+00:00", "latency_band": 0.3, "min_delta_ms": 50}])
        out = run_sql(d, "candidate_status", "select candidate_id, latency_band, min_delta_ms from {x} order by 1")
        self.assertEqual(out.splitlines(), [f"{wf}_c1,NULL,NULL", f"{wf}_c2,0.3,50.0"])

    def test_a_latency_change_kept_from_a_replay_with_its_tables_says_so(self):
        """A kept latency change whose result came from a replay a stored table answered was built and checked,
        as against one kept on a forecast."""
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        latency_run(d)
        wf = "t_2612100000"
        # c3 was kept with no replay of its own.
        write(d, "candidate", [{"candidate_id": f"{wf}_c3", "workflow_run_id": wf, "kind": "latency", "n": 3, "title": "edit 3"}])
        write(d, "candidate_event", [{"candidate_id": f"{wf}_c3", "workflow_run_id": wf, "at": "2026-12-10T04:30:00+00:00",
                                      "event": "kept"}])
        out = run_sql(d, "candidate_status", "select candidate_id, status, status_label from {x} order by 1")
        self.assertEqual(out.splitlines(), [
            f'{wf}_c1,dropped,"tried, not kept: a call was slower with its tables by more than the band"',
            f'{wf}_c2,kept,"kept, built and checked"', f"{wf}_c3,kept,kept"])


class Timeline(unittest.TestCase):
    def test_a_keep_a_later_check_overturned_says_so(self):
        """readthrough T-2: a latency change confirmed, then refused as slower by a later check, read "kept" and
        then "not kept" with nothing between. Its status stays the latest outcome; the timeline says both."""
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        wf = "t_2612100000"
        write(d, "candidate", [{"candidate_id": f"{wf}_c{n}", "workflow_run_id": wf, "kind": "latency", "n": n,
                                "title": f"edit {n}"} for n in (1, 2)])
        write(d, "candidate_event", [
            {"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "at": "2026-12-10T16:00:54+00:00", "event": "kept"},
            {"candidate_id": f"{wf}_c2", "workflow_run_id": wf, "at": "2026-12-10T16:17:09+00:00", "event": "kept"},
            {"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "at": "2026-12-10T16:23:29+00:00", "event": "dropped", "reason": "slower"}])
        out = run_sql(d, "timeline", "select status, status_label from {x} where what = 'candidate' order by \"at\"")
        self.assertEqual(out.splitlines(), ["kept,\"kept at first, then set aside\"",
                                            "kept,kept",
                                            "dropped,\"set aside, not kept\""])
        out = run_sql(d, "timeline", "select label from {x} where status = 'kept' order by \"at\" limit 1")
        self.assertIn("kept at first; set aside at 16:23 when a later check said a call was slower with its "
                      "tables by more than the band", out)
        self.assertEqual(run_sql(d, "candidate_status", f"select status from {{x}} where candidate_id = '{wf}_c1'"),
                         "dropped")


class BeforeAndAfter(unittest.TestCase):
    """The first and latest full measurement of the model people use, for
    quality and for query time, each saying which model it measured."""

    def setUp(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        self.d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.d)

    def test_quality_first_and_latest_average_the_tries_and_add_up(self):
        three_checks(self.d)
        # A rerun of chosen questions is not a full measurement: never first or latest.
        write(self.d, "measurement", [{"run_id": "rerun", "workflow_run_id": "t_2612100000", "kind": "quality",
                                       "role": "baseline", "rerun": 1, "selection": "rerun", "status": "complete",
                                       "started_at": "2026-12-10T09:00:00+00:00"}])
        write(self.d, "answer", [{"run_id": "rerun", "qid": "q1", "attempt": 0, "split": "dev", "outcome": "pass"}])
        out = run_sql(self.d, "quality_history",
                      "select check_n, in_use, is_first, is_latest, right_avg, right_tries, near_avg + wrong_avg"
                      " + right_avg, working_right_avg, holdout_right_avg, state_label, open_run_id"
                      " from {x} order by check_n")
        self.assertEqual(out.splitlines(), [
            "1,true,true,false,1.5,\"2, 1\",4.0,1.5,0.0,Before any change,q-t_2612100000-1a",
            "2,true,false,true,3.5,\"4, 3\",4.0,3.0,0.5,With Quality change 1,q-t_2612100000-2a",
            "3,false,false,false,1.0,\"1, 1\",4.0,1.0,0.0,Not kept: Quality change 2,q-t_2612100000-3a"])
        # Each try adds up to its answers.
        out = run_sql(self.d, "quality_tries", "select distinct right_answers + near_answers + unsure_answers"
                                               " + wrong_answers + no_verdict_answers = answers from {x}")
        self.assertEqual(out, "true")

    def test_an_unsure_answer_is_its_own_count_and_decided_is_right_and_wrong(self):
        """The app's score line names near matches and unsure answers apart
        (score_rules.score_line), and its rate is right over decided."""
        three_checks(self.d)
        mid = ANSWER_RUNS[(self.d, "q-t_2612100000-1a")]["measurement_id"]
        for f in self.d.glob(f"{record.PREFIX}verdict__*.csv"):
            rows = list(csv.DictReader(f.open()))
            if (rows[0]["measurement_id"], rows[0]["qid"]) == (mid, "q4"):
                # try 1a's wrong answer becomes one the judges were not sure of
                detail = {**json.loads(rows[0]["detail_json"]), "outcome": "unsure"}
                record.write_csv(f, list(rows[0]), [{**rows[0], "detail_json": json.dumps(detail)}])
        out = run_sql(self.d, "quality_history", "select check_n, right_avg, near_avg, unsure_avg, wrong_avg,"
                      " decided_avg from {x} order by check_n")
        self.assertEqual(out.splitlines()[0], "1,1.5,1.0,0.5,1.0,2.5")
        # Over the tries in whole answers, for the line beside a number averaged over them.
        out = run_sql(self.d, "quality_history", "select tries, near_total, unsure_total from {x} order by check_n")
        self.assertEqual(out.splitlines()[0], "2,2,1")

    def test_a_check_with_a_voided_try_is_no_quality_measurement(self):
        """Try b of the kept change's check voided: try a alone, with the
        check's VALID verdict, became the latest quality score."""
        three_checks(self.d)
        wf = "t_2612100000"
        write(self.d, "check_run", [{"workflow_run_id": wf, "check_n": n, "side": side, "position": 0,
                                     "run_id": f"q-{wf}-{n}{side}"} for n in (1, 2, 3) for side in "ab"])
        write(self.d, "measurement_void", [{"run_id": "q-t_2612100000-2b", "why": "wrong model"}])
        out = run_sql(self.d, "quality_history", "select check_n, is_latest from {x} order by check_n")
        self.assertEqual(out.splitlines(), ["1,true", "3,false"])

    def test_a_rejected_replay_is_never_on_the_models_line(self):
        """audit N-7: the 242 ms replay of a change that was not kept was a point on the line, and could be
        "the latest"."""
        latency_run(self.d)
        out = run_sql(self.d, "latency_history", "select run_id, in_use, is_first, is_latest, p50_ms, state_label"
                                                  " from {x} order by started_at")
        wf = "t_2612100000"
        self.assertEqual(out.splitlines(), [
            f"l-{wf}-1,true,true,false,709.0,Before any change",
            f"l-{wf}-2,false,false,false,242.0,Not kept: Latency change 1",
            f"l-{wf}-3,true,false,true,26.0,With Latency change 2"])
        out = run_sql(self.d, "kept_changes", "select change_n, candidate_id, measured_run_id from {x}")
        self.assertEqual(out, f"1,{wf}_c2,l-{wf}-3")

    def test_a_baseline_is_credited_with_the_change_its_model_hash_names(self):
        """plan C1: a quality baseline started after a latency change on another package was kept, and was
        credited with it by the clock, though its hash was the quality change's."""
        wf, wl = "t_2612100000", "t_2612100500"
        write(self.d, "candidate", [{"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "kind": "quality", "n": 1},
                                    {"candidate_id": f"{wl}_c1", "workflow_run_id": wl, "kind": "latency", "n": 1}])
        write(self.d, "candidate_event", [
            {"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "at": "2026-12-10T02:00:00+00:00", "event": "kept"},
            {"candidate_id": f"{wl}_c1", "workflow_run_id": wl, "at": "2026-12-10T06:00:00+00:00", "event": "kept"}])
        base = {"kind": "quality", "selection": "all", "status": "complete", "side": "a"}
        ms = [("q-1", wf, "baseline", "", 1, "t", "h0", "00"), ("q-2", wf, "candidate", f"{wf}_c1", 2, "t", "h1", "01"),
              ("q-3", "t_2612100800", "baseline", "", 1, "t", "h1", "08"),
              ("q-4", "t_2612100900", "baseline", "", 1, "", "", "09")]
        write(self.d, "measurement", [{**base, "run_id": r, "workflow_run_id": w, "role": role, "candidate_id": c,
                                       "check_n": n, "package": pkg, "content_hash": h,
                                       "started_at": f"2026-12-10T{hh}:00:00+00:00"} for r, w, role, c, n, pkg, h, hh in ms]
              + [{"run_id": "l-1", "workflow_run_id": wl, "kind": "latency", "role": "confirm", "candidate_id": f"{wl}_c1",
                  "package": "t-dash", "content_hash": "d1", "status": "complete", "started_at": "2026-12-10T05:00:00+00:00"}])
        write(self.d, "answer", [{"run_id": r, "qid": "q1", "attempt": 0, "split": "dev", "outcome": "pass"} for r, *_ in ms])
        out = run_sql(self.d, "quality_history", "select try_run_ids, state_label from {x} order by started_at")
        # q-4 recorded no hash: the clock credits the newest change kept before it.
        self.assertEqual(out.splitlines(), ["q-1,Before any change", "q-2,With Quality change 1",
                                            "q-3,With Quality change 1", "q-4,With Latency change 1"])

    def test_a_full_measurement_is_the_stored_column_else_the_old_test(self):
        """plan C2: the writer's `full` decides; a row written before it existed falls back to the same test."""
        rows = [("old", "", "all", None), ("old-focus", "", "focus", None), ("not-full", "false", "all", None),
                ("full", "true", "all", None), ("rerun", "", "all", 1)]
        write(self.d, "measurement", [{"run_id": r, "workflow_run_id": "w", "kind": "quality", "role": "baseline",
                                       "full": f, "selection": sel, "rerun": rr, "status": "complete",
                                       "started_at": "2026-12-10T01:00:00+00:00"} for r, f, sel, rr in rows])
        write(self.d, "answer", [{"run_id": r, "qid": "q1", "attempt": 0, "outcome": "pass"} for r, *_ in rows])
        self.assertEqual(run_sql(self.d, "quality_tries", "select run_id from {x} order by run_id").splitlines(),
                         ["full", "old"])

    def test_the_latency_pages_latest_replay_is_never_a_rejected_one(self):
        """The Latency page opened on the target's newest replay, whatever it measured: a rejected change's
        replay at the end of a run made it the workload's "now" (audit N-7, N-10)."""
        latency_run(self.d)
        wf = "t_2612100000"
        write(self.d, "candidate", [{"candidate_id": f"{wf}_c3", "workflow_run_id": wf, "kind": "latency", "n": 3}])
        write(self.d, "candidate_event", [{"candidate_id": f"{wf}_c3", "workflow_run_id": wf,
                                           "at": "2026-12-10T05:30:00+00:00", "event": "dropped", "reason": "slower"}])
        write(self.d, "measurement", [{"run_id": f"l-{wf}-4", "workflow_run_id": wf, "kind": "latency",
                                       "role": "confirm", "candidate_id": f"{wf}_c3", "selection": "all",
                                       "status": "complete", "started_at": "2026-12-10T05:00:00+00:00"}])
        write(self.d, "timing", [{"run_id": f"l-{wf}-4", "workflow_run_id": wf, "query_id": "q1", "median_ms": 900.0,
                                  "served_from": "database", "times_run": 1}])
        out = run_sql(self.d, "timing_detail", "select run_id, in_first_replay, in_latest_replay from {x}"
                                                " where in_first_replay or in_latest_replay order by run_id")
        self.assertEqual(out.splitlines(), [f"l-{wf}-1,true,false", f"l-{wf}-3,false,true"])


class QuestionsOfTheSet(unittest.TestCase):
    def test_the_set_is_counted_from_its_members_with_the_members_split(self):
        """plan C3: 88 members with 53 case rows gave 53 questions, and each took the split of its newest case row."""
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        import pull_set
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        qids = [f"q{i:02d}" for i in range(88)]
        # 53 questions have a case row, written as `dev`; a retired question is no member; q00 has a newer
        # revision than its member names, with other text
        write(d, "case", [{"qid": q, "revision": 1, "split": "dev", "state": "selected", "question": f"text {q}"}
                          for q in qids[:53]] + [{"qid": "old", "revision": 1, "state": "retired", "question": "old"}])
        shas = {r["qid"]: r["content_sha"] for r in pull_set.from_csv([d], tables={"case": None})["case"]}
        write(d, "case", [{"qid": "q00", "revision": 2, "split": "dev", "state": "selected", "question": "newer"}])
        write(d, "set_version", [{"set_sha": "s1", "at": "2026-12-10T01:00:00+00:00", "questions": 1}])
        write(d, "set_member", [{"set_sha": "s1", "qid": "gone", "split": "dev", "state": "selected"}])
        write(d, "set_version", [{"set_sha": "s2", "at": "2026-12-10T02:00:00+00:00", "questions": 88}])
        write(d, "set_member", [{"set_sha": "s2", "qid": q, "split": "holdout" if i < 25 else "dev",
                                 "state": "selected", "case_sha": shas.get(q, "")} for i, q in enumerate(qids)])
        out = run_sql(d, "question_status", "select count(*), count(*) filter (where split = 'dev'), "
                                            "count(*) filter (where split = 'holdout'), count(question), "
                                            "count(*) filter (where state = 'retired') from {x}")
        self.assertEqual(out, "89,63,25,54,1")
        self.assertEqual(run_sql(d, "question_status", "select question, split from {x} where qid in ('q00', 'q30', 'q60')"
                                                       " order by qid"), "text q00,holdout\ntext q30,dev\nNULL,dev")


class IncompleteRecord(unittest.TestCase):
    def test_a_member_with_no_case_row_fails_the_build_naming_the_question(self):
        """plan B3: a hand-trimmed recording lost 35 questions' case rows, and the app showed gaps."""
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        import pull_set
        # Only `case` has a question column. record_test.py refuses an unknown
        # column for the whole process, so a stray one failed here when both ran.
        write(d, "case", [{"qid": q, "revision": 1, "question": f"question {q}"} for q in ("q1", "q2")])
        write(d, "golden", [{"qid": q, "revision": 1} for q in ("q1", "q2")])
        sha = {(t, r["qid"]): r["content_sha"]
               for t, rs in pull_set.from_csv([d], tables={"case": None, "golden": None}).items() for r in rs}
        write(d, "set_member", [{"set_sha": "s", "qid": q, "split": "dev", "case_sha": sha["case", q],
                                 "golden_sha": sha["golden", q]} for q in ("q1", "q2")])
        with contextlib.redirect_stdout(io.StringIO()):
            history_model.main(["--csv", str(d), "--out", str(d / "history.malloy")])  # complete: it builds
        (d / f"{record.PREFIX}case__case_1.csv").unlink()  # q2's case row
        with contextlib.redirect_stdout(io.StringIO()), self.assertRaises(SystemExit) as e:
            history_model.main(["--csv", str(d), "--out", str(d / "history.malloy")])
        self.assertIn("1 question(s) name a case or golden row that is not stored", str(e.exception))
        self.assertIn(f"t/q2: case_sha {sha['case', 'q2'][:12]} named by set_member s", str(e.exception))

    def test_building_the_app_says_its_server_must_watch_the_package(self):
        """Live: a rebuilt app did not show until the truth server was started with --watch-env truth."""
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        write(d, "case", [{"qid": "q1", "revision": 1, "question": "question q1"}])
        (d / "set").mkdir()
        (d / "set" / "eval.toml").write_text('[truth]\nenvironment = "truth"\n')
        (d / "app").mkdir()
        err = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err):
            history_model.main(["--csv", str(d), "--package", str(d / "app"), "--new-package", "--set", str(d / "set")])
        self.assertIn("# the app shows this version only on a server that watches its folder: start it once with "
                      "eval.py serve truth --set <set> --watch-env truth --reinit (reference/optimizing-locally.md); "
                      "a server started without --watch-env keeps serving the version it published", err.getvalue())


def search_loop_rows(d: pathlib.Path) -> tuple:
    """What the boxes write for one search check: a workload, a subject, a measurement, its scorecard
    and findings, a candidate, a comparison and a decision dropping it (boxes/fixtures.py's chain)."""
    from boxes import compare, decide, diagnose_search, fixtures, values
    from boxes.store import Store
    with tempfile.TemporaryDirectory() as t:
        w, m, _, sc = fixtures.chain(pathlib.Path(t))
    st, s = Store(d, "t"), fixtures.SUBJECT
    cand = values.Candidate(base_subject_id=s.id, diff="--- a\n+++ b\n", aims=["missed"], title="say spend")
    c = compare.compare(sc, sc)
    dec = decide.decide(c, decide.SEARCH_RULE, cand.aims, cand.id, at="2026-12-11T00:00:00+00:00")
    st.write_workload(w)
    st.write_subject(s)
    st.write_measurement(m, s, w)
    st.write_scorecard(sc)
    st.write_findings(sc.id, diagnose_search.diagnose(sc, m, at="2026-12-11T00:00:00+00:00"))
    st.write_candidate(cand)
    st.write_comparison(c)
    st.write_decision(dec, c)
    return sc, c, dec


def other_instrument_rows(d: pathlib.Path) -> None:
    """What the boxes write for the other three instruments: an answer run read back (its calls are the
    search fixture's, so it writes tool_call rows as a real one does), a replay scored against itself,
    and a simulation of one candidate's table, each compared and decided."""
    from boxes import compare, decide, fixtures, measure_replay, score_replay, score_simulation, values
    from boxes.store import Store
    from simulate_test import OBJ, ROWS
    st, at = Store(d, "t"), "2026-12-11T00:00:00+00:00"
    with tempfile.TemporaryDirectory() as t:
        w, m, _, _ = fixtures.chain(pathlib.Path(t))
    s = fixtures.SUBJECT
    m = values.Measurement(instrument="answer", workload_id=w.id, subject_id=s.id, search_mode=s.search_mode,
                           started_at=at, ended_at=at, finished=True, items=m.items)
    sc = values.Scorecard(instrument="answer", measurement_id=m.id, golden_id="ky-1", workload_id=w.id,
                          workload_version=w.version, subject_id=s.id, search_mode=s.search_mode,
                          statuses=["pass", "near", "fail"], totals={"items": len(m.items)}, at=at,
                          items=[{"qid": i["qid"], "status": "pass", "score": 1.0, "verdict": "match",
                                  "judge_doubt": None, "doubted": False, "split": "dev"} for i in m.items])
    for x in (w, s):
        (st.write_workload if x is w else st.write_subject)(x)
    st.write_measurement(m, s, w)
    st.write_scorecard(sc)
    rs = values.Subject(content_hash="c0ffee", environment="e", package="p", model_path="m.malloy", mcp_url="",
                        publisher="http://localhost:2", search_mode="", gate="")
    items = [{"qid": r["qid"], "query": f"run: order_items -> {r['qid']}", "modelPath": "m.malloy"} for r in ROWS]
    rw = values.Workload(set_name="q", version="v1", items=items)
    rm = measure_replay.measurement_of(items, [{**r, "query": i["query"], "givens": None, "error": None,
                                                "rows_sha": "s1", "served_from": ["none"]}
                                               for r, i in zip(ROWS, items)],
                                       {}, rs.id, rw.id, at, at)
    st.write_workload(rw)
    st.write_subject(rs)
    st.write_measurement(rm, rs, rw)
    replay = score_replay.score(rm, score_replay.goldens(rm, rw.id), rw)
    cand = score_simulation.candidate_of({"option": "rollup", "tables": [{"kind": "rollup", "source": "order_items",
                                          "grain": ["category"], "measures": ["total_sales"]}]}, rs.id, ["by_category"])
    before, after = score_simulation.score(rm, rw, OBJ), score_simulation.score(rm, rw, OBJ, cand)
    st.write_candidate(cand)
    for x in (replay, before, after):
        st.write_scorecard(x)
    for rule, a, b in ((decide.replay_rule(0.2, 10.0), replay, replay), (decide.SIMULATION_RULE, before, after)):
        c = compare.compare(a, b)
        st.write_comparison(c)
        st.write_decision(decide.decide(c, rule, cand.aims, cand.id, at=at), c)


# The parts that hold what the boxes wrote, or read it on purpose: every other part must not move. The
# stored tool_call, search_target, search_hit and model_edit rows move; the parts the app reads do not.
BOX_PARTS = {"workload", "workload_item", "subject", "subject_field", "measurement_item", "scorecard", "verdict", "search_need",
             "comparison", "comparison_item", "finding", "scorer", "decision", "rule_decision",
             "candidate_target", "model_edit", "measurement_stored", "candidate_stored", "box_runs",
             "tool_call_stored", "search_target_stored", "search_hit_stored", "search_scorecards",
             "search_comparisons", "finding_item"}


def every_part(d: pathlib.Path) -> dict[str, str]:
    """A hash of every row of every part, in one DuckDB call."""
    write_confirms(d)
    parts = {t: [f"read_csv('{f}', all_varchar = true)" for f in sorted(d.glob(f"{record.PREFIX}{t}__*.csv"))]
             for t in record.SCHEMA}
    src = history_model.sources(parts, "t")
    sql = "".join(f"select '{n}' as part, md5(coalesce(string_agg(x::varchar, '|' order by x::varchar), ''))"
                  f" from ({b}) x;\n" for n, b in sorted(src.items()))
    if not shutil.which("duckdb"):
        raise unittest.SkipTest("no DuckDB CLI")
    r = subprocess.run(["duckdb", "-csv", "-noheader"], input=sql, capture_output=True, text=True)
    if r.returncode:
        raise AssertionError(r.stderr[:1000])
    return dict(line.split(",") for line in r.stdout.split())


class SearchLoop(unittest.TestCase):
    def setUp(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        self.d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.d)

    def test_every_box_instrument_beside_an_old_run_moves_no_number(self):
        """The boxes write measurement, candidate, decision and tool_call rows for all four instruments; none
        may read as an answer run's or a latency run's, and the answer instrument's copy of a run's calls
        is not counted twice."""
        for old_run in (three_checks, latency_run):
            with self.subTest(old_run.__name__):
                d = pathlib.Path(tempfile.mkdtemp())
                self.addCleanup(shutil.rmtree, d)
                old_run(d)
                before = every_part(d)
                answers = int(run_sql(d, "verdict", "select count(*) from {x} where instrument = 'answer'"))
                with contextlib.redirect_stdout(io.StringIO()):
                    search_loop_rows(d)
                    other_instrument_rows(d)
                after = every_part(d)
                moved = sorted(n for n in before if before[n] != after[n])
                self.assertEqual([n for n in moved if n not in BOX_PARTS], [])
                # The boxes' own sources did see them.
                for n in ("search_scorecards", "verdict", "tool_call_stored"):
                    self.assertIn(n, moved)
                self.assertEqual(run_sql(d, "verdict", "select count(*) from {x} where instrument = 'answer'"),
                                 str(answers + 4))
                self.assertEqual(run_sql(d, "verdict", "select count(distinct scorecard_id) from {x} "
                                         "where instrument in ('replay', 'simulation')"), "3")

    def test_the_search_loop_sources_read_found_share_and_each_decision(self):
        with contextlib.redirect_stdout(io.StringIO()):
            sc, c, dec = search_loop_rows(self.d)
        # One of four items is found (ready); the other three are a miss and two undecided.
        self.assertEqual(run_sql(self.d, "search_scorecards", "select scorecard_id, found, items, found_share, "
                                 "working_found, working_items, recall_exact from {x}"),
                         f"{sc.id},1,4,0.25,1,4,0.5")
        self.assertEqual(run_sql(self.d, "search_comparisons", "select comparison_id, candidate_title, result, "
                                 "base_found_share, candidate_found_share, items_same from {x}"),
                         f"{c.id},say spend,dropped,0.25,0.25,4")
        self.assertEqual(run_sql(self.d, "finding", "select cause, need, owner, qids from {x} order by cause"),
                         "not returned,measure:customers:total_spend,model,missed")


if __name__ == "__main__":
    unittest.main()
