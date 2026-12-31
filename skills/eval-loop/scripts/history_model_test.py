#!/usr/bin/env python3
"""Tests for history_model.py and the model it lays down: read through a real
Publisher over rows record.py writes (history_server.model_rows), and the SQL
it still writes, run in the DuckDB CLI. Most of the model's tests live in record_test.py, beside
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
import history_server  # noqa: E402
import record  # noqa: E402
import record_io  # noqa: E402
import record_schema  # noqa: E402


def model_rows(d: pathlib.Path, query: str) -> list[dict]:
    """`query` through the history model, as a real Publisher runs it, over the rows record.py wrote in `d`
    (history_server.model_rows). Skipped when Publisher is not built."""
    write_confirms(d)
    return history_server.model_rows(d, query)


def run_sql(d: pathlib.Path, part: str, select: str) -> str:
    """`select` (with {x} for the part) over the rows record.py wrote in `d`, as CSV with no header: the
    sources history_model.py still writes as SQL (the search tables, the answer verdict's columns)."""
    write_confirms(d)
    parts = history_server.stored(d)
    if not shutil.which("duckdb"):
        raise unittest.SkipTest("no DuckDB CLI")
    body = history_model.sources(parts)[part]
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
    tables had, as each replay's Measurement and the Scorecard of its times
    (fixture_values.replay_values, the one map from that shape), with the
    run's measurement row naming it.
    A replay's items are written again with every row given for it so far."""
    import fixture_values
    for r in rows:
        r = {k: "" if v is None else str(v).lower() if isinstance(v, bool) else str(v)
             for k, v in {"target": "t", **r}.items()}
        REPLAY_ROWS.setdefault((d, r["run_id"]), {"timing": [], "timing_call": []})[table].append(r)
    for run in {r["run_id"] for r in rows}:
        got = REPLAY_ROWS[(d, run)]
        for f in d.glob(f"{record_schema.PREFIX}measurement_item__{run}.csv"):
            f.unlink()
        files = [f for f in d.glob(f"{record_schema.PREFIX}measurement__*.csv")
                 if any(x["run_id"] == run for x in csv.DictReader(f.open()))]
        first = (got["timing"] or got["timing_call"])[0]
        m = next((x for f in files for x in csv.DictReader(f.open()) if x["run_id"] == run),
                 {"run_id": run, "target": first["target"], "workflow_run_id": first.get("workflow_run_id", ""),
                  "kind": "latency"})
        made = fixture_values.replay_values(run, got["timing"], got["timing_call"], m)
        ANSWER_RUNS[(d, run)] = {"measurement_id": made.pop("_measurement_id")[0]["id"], "instrument": "replay"}
        for f in [*d.glob(f"{record_schema.PREFIX}replay_call__{run}.csv"), *d.glob(f"{record_schema.PREFIX}scorecard__{run}.csv")]:
            f.unlink()
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(d, "measurement_item", run, made["measurement_item"])
            record_io.write(d, "scorecard", run, made["scorecard"])
            if made["replay_call"]:
                record_io.write(d, "replay_call", run, made["replay_call"])
        for f in files:
            kept = list(csv.DictReader(f.open()))
            record_io.write_csv(f, record_schema.columns("measurement"), [
                {**x, **ANSWER_RUNS[(d, run)]} if x["run_id"] == run else x for x in kept])
        if not files:
            write(d, "measurement", [{k: m[k] for k in ("run_id", "workflow_run_id", "kind", "target")}])


def write_confirms(d: pathlib.Path) -> None:
    """Each confirm replay in the folder's rows that has no stored Comparison,
    with its Comparison and the Decision its recorded outcome holds, as the
    converter makes them for an old record (fixture_values.old_confirms, the
    one map from that shape). Written again on every call over its own files
    (`fx_cf_`), so timings written later are compared too."""
    import fixture_values
    for f in d.glob(f"{record_schema.PREFIX}*__fx_cf_*.csv"):
        f.unlink()

    def rows(t: str) -> list[dict]:
        if t in record_schema.ROW_KINDS:
            return [record_schema.as_kind(t, r) for f in sorted(d.glob(f"{record_io.table_name(t, '')}*.csv"))
                    for r in csv.DictReader(f.open()) if r.get(record_schema.FROM_TABLE) == t]
        return [r for f in sorted(d.glob(f"{record_schema.PREFIX}{t}__*.csv")) for r in csv.DictReader(f.open())]
    replays = {r["run_id"]: r for r in rows("measurement") if r.get("instrument") == "replay"}
    events: dict[str, list[dict]] = {}
    for r in rows("measurement_item"):
        if r.get("run_id") in replays:
            events.setdefault(r["run_id"], []).append(json.loads(r["event_json"]))
    compared = {r.get("candidate_run_id") for r in rows("comparison")}
    with contextlib.redirect_stdout(io.StringIO()):
        for r, made in fixture_values.old_confirms(rows("candidate_run"), replays, events, compared,
                                                   rows("candidate_event")):
            for t, got in made.items():
                record_io.write(d, t, f"fx_cf_{r['run_id']}", got)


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
            n = len(list(d.glob(f"{record_io.table_name(table, '')}*.csv")))
            record_io.write(d, table, f"{table}_{n}", [{"target": "t", **row}])


def write_checks(d: pathlib.Path, table: str, rows: list[dict]) -> None:
    """Checks, given in the columns the check, check_run, check_split and flip
    tables had, as the stored Check of each and the flip Findings
    (fixture_values.check_values and flip_value, the one map from that shape).
    A check's runs and splits may come in later calls, so each Check is written
    again over its own file."""
    import fixture_values
    text = [{k: "" if v is None else str(v) for k, v in {"target": "t", **r}.items()} for r in rows]
    from boxes import store
    if table == "flip":
        found = [fixture_values.flip_value(r) for r in text]
        write(d, "finding", found)
        return write(d, "finding_item", [{"finding_id": f["finding_id"], "workflow_run_id": f["workflow_run_id"], "target": f["target"],
                                          "qid": i["qid"], "seq": 1, **{c: i.get(c) for c in store.FLIP_ITEM}}
                                         for f in found for i in json.loads(f["items_json"])])
    got = OLD_CHECKS.setdefault(d, {})
    got.setdefault(table, []).extend(text)
    same = lambda r, k: (r.get("workflow_run_id"), str(r.get("check_n"))) == (k.get("workflow_run_id"), str(k.get("check_n")))  # noqa: E731
    for k in got.get("check", []):
        row = record_io.check_row("check", fixture_values.check_values(
            k, [r for r in got.get("check_run", []) if same(r, k)], [r for r in got.get("check_split", []) if same(r, k)]))
        name = f"fx_{k.get('workflow_run_id')}_{k.get('check_n')}"
        record_io.write_csv(d / f"{record_schema.PREFIX}check__{name}.csv", record_schema.columns("check"), [row])
        held = types.SimpleNamespace(runs=json.loads(row["runs_json"] or "{}"), splits=json.loads(row["splits_json"] or "{}"))
        names = {"workflow_run_id": k.get("workflow_run_id"), "check_n": k.get("check_n")}
        for t, made in (("check_try_run", store.try_runs(held, names, k.get("target") or "")),
                        ("check_try_split", store.try_splits(held, names, k.get("target") or ""))):
            # Written over its own file (a kind of the stored check_item table: record_schema.MERGED_INTO).
            record_io.write_csv(d / f"{record_io.table_name(t, name)}.csv", record_schema.table_columns(record_schema.MERGED_INTO[t]),
                             [record_schema.as_stored(t, record_io.check_row(t, r)) for r in made])


def write_answers(d: pathlib.Path, rows: list[dict]) -> None:
    """Answers, given in the columns the answer table had, as each run's
    Measurement and Scorecard (fixture_values.answer_values, the one map
    from that shape), with the run's measurement row naming the Measurement."""
    import fixture_values
    runs: dict[str, list[dict]] = {}
    for r in rows:
        runs.setdefault(r["run_id"], []).append({k: "" if v is None else str(v).lower() if isinstance(v, bool)
                                                 else str(v) for k, v in {"target": "t", **r}.items()})
    for run, answers in runs.items():
        files = [f for f in d.glob(f"{record_schema.PREFIX}measurement__*.csv")
                 if any(x["run_id"] == run for x in csv.DictReader(f.open()))]
        m = next((x for f in files for x in csv.DictReader(f.open()) if x["run_id"] == run),
                 {"run_id": run, "target": "t", "workflow_run_id": answers[0].get("workflow_run_id", ""),
                  "kind": "quality"})
        made = fixture_values.answer_values(run, answers, [], m)
        ANSWER_RUNS[(d, run)] = {"measurement_id": made.pop("_measurement_id")[0]["id"], "instrument": "answer"}
        for t, got in made.items():
            write(d, t, got)
        for f in files:
            kept = list(csv.DictReader(f.open()))
            record_io.write_csv(f, record_schema.columns("measurement"), [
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


class WhatTheServerRanked(unittest.TestCase):
    """The owner's screenshot: for one search target, every candidate with its cosine, its keyword score and
    whether it was served, the needed field marked. The record keeps the server's trace, and the model
    reads it with each field's doc beside it."""

    def test_the_candidate_table_of_one_target_flags_the_needed_field_and_carries_its_doc(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        wf = "t_2612140000"
        cand = lambda rank, eid, cos, cr, bm, kr, served, cut: {  # noqa: E731
            "run_id": "ms-1", "workflow_run_id": wf, "target": "t", "qid": "q", "attempt": 1, "seq": 1, "target_index": 0,
            "target_type": "measure", "target_text": "number of sites", "picking": "unjudged", "fused_rank": rank,
            "entity_id": eid, "kind": "measure", "source": eid.split(":")[1], "field": eid.split(":")[2], "cosine": cos,
            "facet": "derived", "cosine_rank": cr, "bm25": bm, "keyword_rank": kr, "kept": True, "served": served,
            "for_target": served, "picked_by_model": None, "cut_by": cut}
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(d, "measurement", "s1", [{"run_id": f"s-{wf}-base1", "measurement_id": "ms-1", "workflow_run_id": wf,
                                                   "target": "t", "instrument": "search", "subject_id": "sb-1",
                                                   "content_hash": "c0ffee", "started_at": "2026-12-14T00:00:00+00:00",
                                                   "retrieval_mode": "semantic"}])
            record_io.write(d, "scorecard", "sc1", [{"scorecard_id": "sc-1", "measurement_id": "ms-1", "target": "t",
                                                  "instrument": "search", "subject_id": "sb-1"}])
            record_io.write(d, "search_need", "sc1", [{"scorecard_id": "sc-1", "measurement_id": "ms-1", "target": "t", "qid": "q",
                                                    "need": "measure:observations:site_count", "delivery": "missing"}])
            record_io.write(d, "subject_field", "sb1", [{"subject_id": "sb-1", "target": "t", "model_path": "index.malloy",
                                                      "source": "observations", "name": "site_count", "kind": "measure",
                                                      "described": True, "indexed": False,
                                                      "doc": "Number of distinct sites. Valid rows only, never the rest.",
                                                      "rule_sentences": "Valid rows only, never the rest.", "rule_words": "only"}])
            record_io.write(d, "search_candidate", "ms1", [
                cand(1, "measure:sites:site_description_count", 0.5476, 3, 0.8291, 1, True, ""),
                cand(2, "measure:sites:described_site_count", 0.5645, 2, 0.8174, 2, True, ""),
                cand(3, "measure:observations:site_count", 0.5671, 1, 0.7184, 5, False, "top_hits")])
        rows = model_rows(d, f"run: search_candidates -> of_target + {{ where: check_run = 's-{wf}-base1' and qid = 'q' }}")
        self.assertEqual([(r["fused_rank"], r["field_name"], r["needed"], r["cosine_rank"], r["keyword_rank"], r["served"], r["cut_by"])
                          for r in rows],
                         [(1, "sites.site_description_count", False, 3, 1, True, None),
                          (2, "sites.described_site_count", False, 2, 2, True, None),
                          (3, "observations.site_count", True, 1, 5, False, "top_hits")])
        need = rows[2]
        # How the check was ranked and who picked, so a page can offer each check that holds a trace by name.
        self.assertEqual(need["search_mode"], "semantic")
        self.assertEqual((need["target_type"], need["target_text"], need["picking"], need["cosine"], need["bm25"], need["doc"],
                          need["rule_sentences"], need["rule_words"]),
                         ("measure", "number of sites", "unjudged", 0.5671, 0.7184,
                          "Number of distinct sites. Valid rows only, never the rest.", "Valid rows only, never the rest.", "only"))
        (cut,) = model_rows(d, "run: search_candidates -> needed_and_cut")
        self.assertEqual((cut["field_name"], cut["fused_rank"], cut["cut_by"]), ("observations.site_count", 3, "top_hits"))


class CandidateStatus(unittest.TestCase):
    def test_a_reopened_candidates_last_activity_is_its_reopening(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        cid, wf = "t_2612040721_c1", "t_2612040721"
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(d, "candidate", cid, [{"candidate_id": cid, "workflow_run_id": wf,
                                                "target": "t", "kind": "quality", "title": "x"}])
            for i, (ev, day) in enumerate([("open", "01"), ("dropped", "02"), ("reopened", "03")]):
                record_io.write(d, "candidate_event", f"{cid}_{i}", [{
                    "candidate_id": cid, "workflow_run_id": wf, "target": "t",
                    "at": f"2026-12-{day}T09:00:00+00:00", "event": ev, "reason": ""}])
        (row,) = model_rows(d, "run: candidate_status -> { select: status, last_event_at }")
        # It reads as open again, and was last active when it was reopened.
        self.assertEqual(row["status"], "open")
        self.assertTrue(str(row["last_event_at"]).startswith("2026-12-03"), row)


class ModelInUse(unittest.TestCase):
    """audit N-6 and N-8: after a kept change, the latest measurement of the
    model people use is the kept candidate's own check, not the baseline
    before it; a candidate that was not kept is never a point."""

    def test_recently_asked_reads_the_model_in_use(self):
        """plan C4: recently-asked dropped every candidate's check, kept ones too. history_malloy_test checks
        stability the same way."""
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        three_checks(d)
        got = model_rows(d, "run: recently_asked -> { select: check_n, in_use, n, window_asks; order_by: check_n }")
        self.assertEqual([(r["check_n"], r["in_use"]) for r in got], [(1, True), (2, True), (3, False)])
        # With no asks in the logs there is no headline, and no window of the logs.
        self.assertEqual({(r["n"], r["window_asks"]) for r in got}, {(0, None)})


class Voided(unittest.TestCase):
    """plan B5: a voided measurement counts in no number, and a voided step says so with its reason."""

    def test_a_voided_measurement_is_left_out_of_every_number_but_its_own_page(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        three_checks(d)
        wf = "t_2612100000"
        write(d, "measurement_void", [{"run_id": f"q-{wf}-2b", "workflow_run_id": wf, "by": "a person",
                                       "at": "2026-12-10T05:00:00+00:00", "why": "ran on the wrong model"}])
        write(d, "case", [{"qid": q, "revision": 1, "question": q} for q in ("q1", "q2", "q3", "q4")])
        write(d, "check_run", [{"workflow_run_id": wf, "check_n": n, "side": sd, "position": 0,
                                "run_id": f"q-{wf}-{n}{sd}"} for n in (1, 2, 3) for sd in "ab"])
        wf_step = {"workflow_run_id": wf, "seq": 3, "task": "measure-quality", "command": True}
        write(d, "step", [{**wf_step, "event": e, "status": st, "why": why, "at": f"2026-12-10T0{i}:00:00+00:00"}
                          for i, (e, st, why) in enumerate((("started", "", ""), ("ended", "done", ""),
                                                            ("voided", "", "redone under a new label")))])
        # 6 tries of 4 questions, less the voided try's 4. The fixture's old near
        # matches are wrong now (fixture_values.py), so every answer is scored.
        (q,) = model_rows(d, "run: questions -> { aggregate: scored is answers_scored.sum() }")
        self.assertEqual(q["scored"], 20)
        (m,) = model_rows(d, f"run: measurement_totals -> {{ where: run_id = 'q-{wf}-2b'; select: label, voided, void_why }}")
        self.assertEqual((m["label"], m["voided"], m["void_why"]),
                         ("with Quality change 1 · try 2 of 2 · voided", True, "ran on the wrong model"))
        # A voided step reads voided, with its reason (the app says the status in words: words.js statusWords).
        (st,) = model_rows(d, "run: steps -> { select: status, void_why }")
        self.assertEqual((st["status"], st["void_why"]), ("voided", "redone under a new label"))


class Timeline(unittest.TestCase):
    def test_a_check_in_the_timeline_counts_the_questions_it_could_score(self):
        # It said "9 and 9 of 15 right" under two tries that each said "9 of 11 right".
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        write(d, "check", [{"workflow_run_id": "w", "check_n": n, "role": "", "verdict": "VALID", "cases": 15,
                            "no_golden": k, "passed_a": 9, "passed_b": 9, "at": f"2026-12-10T0{n}:30:00+00:00"}
                           for n, k in ((1, 4), (2, 1), (3, 0))])
        got = model_rows(d, "run: timeline -> by_time + { where: what = 'check' }")
        self.assertEqual([r["detail"] for r in got],
                         ["9 and 9 of 11 right, 4 questions left out", "9 and 9 of 14 right, 1 question left out",
                          "9 and 9 of 15 right"])

    def test_a_keep_a_later_check_overturned_says_so(self):
        """readthrough T-2: a latency change confirmed, then refused as slower by a later check, read "kept" and
        then "not kept" with nothing between. Its status stays the latest outcome; the timeline carries both, and
        the app says them (words.test.mjs pins the words)."""
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        wf = "t_2612100000"
        write(d, "workflow", [{"workflow_run_id": wf, "started_at": "2026-12-10T16:00:00+00:00"}])
        write(d, "candidate", [{"candidate_id": f"{wf}_c{n}", "workflow_run_id": wf, "kind": "latency", "n": n,
                                "title": f"edit {n}"} for n in (1, 2)])
        write(d, "candidate_event", [
            {"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "at": "2026-12-10T16:00:54+00:00", "event": "kept"},
            {"candidate_id": f"{wf}_c2", "workflow_run_id": wf, "at": "2026-12-10T16:17:09+00:00", "event": "kept"},
            {"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "at": "2026-12-10T16:23:29+00:00", "event": "dropped", "reason": "slower"}])
        got = model_rows(d, "run: timeline -> by_time + { where: what = 'candidate' }")
        self.assertEqual([(r["status"], r["overturned"], r["next_hhmm"], r["next_reason"], r["prev_outcome"], r["name"])
                          for r in got],
                         [("kept", True, "16:23", "slower", None, "Latency change 1"),
                          ("kept", False, None, None, None, "Latency change 2"),
                          ("dropped", False, None, None, "kept", "Latency change 1")])
        (c1,) = model_rows(d, f"run: candidate_status -> {{ where: candidate_id = '{wf}_c1'; select: status }}")
        self.assertEqual(c1["status"], "dropped")


class QuestionsOfTheSet(unittest.TestCase):
    def test_the_set_is_counted_from_its_members_with_the_members_split(self):
        """plan C3: 88 members with 53 case rows gave 53 questions, and each took the split of its newest case row."""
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
        (n,) = model_rows(d, "run: questions -> { aggregate: n is count(), dev is count() { where: split = 'dev' }, "
                             "holdout is count() { where: split = 'holdout' }, "
                             "asked is count() { where: question is not null }, "
                             "retired is count() { where: state = 'retired' } }")
        self.assertEqual((n["n"], n["dev"], n["holdout"], n["asked"], n["retired"]), (89, 63, 25, 54, 1))
        got = model_rows(d, "run: questions -> { where: qid = 'q00' | 'q30' | 'q60'; select: qid, question, split; "
                            "order_by: qid }")
        self.assertEqual([(r["question"], r["split"]) for r in got],
                         [("text q00", "holdout"), ("text q30", "dev"), (None, "dev")])


class IncompleteRecord(unittest.TestCase):
    def test_a_member_with_no_case_row_fails_the_build_naming_the_question(self):
        """plan B3: a hand-trimmed recording lost 35 questions' case rows, and the app showed gaps."""
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        import pull_set
        # Only `case` has a question column. A stray one is refused wherever
        # R_REFUSE_UNKNOWN_COLUMNS is 1 (record_test.py turns it on for its own tests).
        write(d, "case", [{"qid": q, "revision": 1, "question": f"question {q}"} for q in ("q1", "q2")])
        write(d, "golden", [{"qid": q, "revision": 1} for q in ("q1", "q2")])
        sha = {(t, r["qid"]): r["content_sha"]
               for t, rs in pull_set.from_csv([d], tables={"case": None, "golden": None}).items() for r in rs}
        write(d, "set_member", [{"set_sha": "s", "qid": q, "split": "dev", "case_sha": sha["case", q],
                                 "golden_sha": sha["golden", q]} for q in ("q1", "q2")])
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI: the local store is Parquet")
        pkg = d / "pkg"

        def build():
            shutil.rmtree(pkg / "rows", ignore_errors=True)
            record.local_load(pkg / "rows", sorted(d.glob(f"{record_schema.PREFIX}*.csv"), key=record_io.name_order))
            history_model.main(["--record", "local", "--out", str(pkg / "history.malloy")])
        with contextlib.redirect_stdout(io.StringIO()):
            build()  # complete: it builds
        (d / f"{record_schema.PREFIX}case__case_1.csv").unlink()  # q2's case row
        with contextlib.redirect_stdout(io.StringIO()), self.assertRaises(SystemExit) as e:
            build()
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
            history_model.main(["--record", "hosted", "--package", str(d / "app"), "--new-package", "--set",
                                str(d / "set")])
        self.assertIn("# the app shows this version only on a server that watches its folder: start it once with "
                      "eval.py serve truth --set <set> --watch-env truth, adding --reinit on a release before 0.28.0 "
                      "(reference/optimizing-locally.md); "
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


# The numbers the app shows, through the model: none may move when the boxes write their rows.
NUMBER_VIEWS = [f"run: {v} + {{ where: target = 't' }}" for v in (
    "names -> every", "measurement_totals -> { select: run_id, label, passed, questions, p50_ms, total_ms; order_by: run_id }",
    "candidates -> candidate_row", "quality_points -> trend", "workflows -> run_row", "timeline -> by_time",
    "latency_history -> over_time", "quality_history -> over_time", "questions -> by_question")]
# The SQL parts that hold what the boxes wrote, or read it on purpose: every other part must not move. The
# stored tool_call, search_target, search_hit and model_edit rows move, and so do the stored measurement and
# candidate tables; the parts the app reads do not.
BOX_PARTS = {"measurement", "candidate", "workload", "workload_item", "subject", "subject_field", "measurement_item", "scorecard", "verdict", "search_need",
             "comparison", "comparison_item", "finding", "scorer", "decision",
             "candidate_target", "model_edit", "measurement_stored", "candidate_stored", "box_runs",
             "tool_call_stored", "search_target_stored", "search_hit_stored", "search_scorecards",
             "search_comparisons", "finding_item", "search_try", "try_field",
             # the shared stored tables a box's kinds of row are read from (record_schema.MERGED_INTO)
             "call", "call_field"}


def every_part(d: pathlib.Path) -> dict[str, str]:
    """A hash of every row of every part, in one DuckDB call."""
    write_confirms(d)
    parts = history_server.stored(d)
    src = history_model.sources(parts)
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
                write_confirms(d)
                numbers = history_server.model_views(d, NUMBER_VIEWS)
                answers = int(run_sql(d, "verdict", "select count(*) from {x} where instrument = 'answer'"))
                with contextlib.redirect_stdout(io.StringIO()):
                    search_loop_rows(d)
                    other_instrument_rows(d)
                after = every_part(d)
                moved = sorted(n for n in before if before[n] != after[n])
                self.assertEqual([n for n in moved if n not in BOX_PARTS], [])
                # Every number the app shows reads the same: the boxes' rows are none of them.
                write_confirms(d)
                for q, was, now in zip(NUMBER_VIEWS, numbers, history_server.model_views(d, NUMBER_VIEWS)):
                    self.assertEqual(now, was, q)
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
        # One of four items is found by the first search; one never got its field; two were not judged. The
        # share is over the two with one of the four ranked search outcomes.
        self.assertEqual(run_sql(self.d, "search_scorecards", "select scorecard_id, found, items, found_share, "
                                 "working_found, working_items, search_outcome_score, ranked_by from {x}"),
                         f"{sc.id},1,4,0.5,1,2,0.5,lexical")
        self.assertEqual(run_sql(self.d, "search_comparisons", "select comparison_id, candidate_title, result, "
                                 "base_found_share, candidate_found_share, items_same from {x}"),
                         f"{c.id},say spend,dropped,0.5,0.5,4")
        self.assertEqual(run_sql(self.d, "finding", "select cause, need, owner, qids from {x} order by cause"),
                         "no_trace,measure:customers:total_spend,model,missed")


if __name__ == "__main__":
    unittest.main()


class WordsInOnePlace(unittest.TestCase):
    """Each list of words for a code lives in one place: its Python home (record.py, decide_rules), which rules.json
    carries whole for the app. The model returns codes; the app says them (words.js). No model file holds a second
    copy of a list."""

    LISTS = (("status_words", "STATUS_LABEL"), ("stop_reasons", "STEP_REASON_LABEL"), ("tasks", "TASK_LABEL"),
             ("selections", "SELECTION_LABEL"), ("fallbacks", "FALLBACK_LABEL"), ("check_tests", "TEST_LABEL"),
             ("flip_classes", "FLIP_LABEL"))

    def homes(self) -> dict[str, dict[str, str]]:
        from boxes.decide_rules import REASON_WORDS
        return {**{key: getattr(record_schema, name) for key, name in self.LISTS}, "reasons": REASON_WORDS,
                "kinds": record_schema.KIND_LABEL}

    def test_rules_json_carries_each_list_as_its_home_states_it(self):
        rules = json.loads((history_model.TEMPLATE / "rules.json").read_text())
        for key, name in self.LISTS:
            self.assertEqual(rules[key], getattr(record_schema, name), f"rules.json {key} is not record_schema.{name}")
        from boxes.decide_rules import KEPT_REPLAYED_WORDS, REASON_WORDS
        self.assertEqual({k: v["words"] for k, v in rules["reasons"].items()}, REASON_WORDS)
        self.assertEqual({k["kind"]: k["kind_label"] for k in rules["kinds"]}, record_schema.KIND_LABEL)
        self.assertEqual(rules["kept_replayed"], KEPT_REPLAYED_WORDS)

    def test_no_model_file_holds_a_second_copy_of_a_list(self):
        # A word that says more than its code (not "done" for done, nor "Report" for report) is a copy wherever a
        # model file has it as a string.
        files = {f.name: f.read_text() for f in history_model.PACKAGE_TEMPLATE.glob("*.malloy*")}
        found = []
        for key, words in self.homes().items():
            for code, said in words.items():
                if said.lower().replace(" ", "_") == code.lower():
                    continue
                lit = "'" + said.replace("\\", "\\\\").replace("'", "\\'") + "'"
                found += [f"{name}: {key}.{code}" for name, text in files.items() if lit in text]
        self.assertEqual(found, [], "say these in the app from rules.json; the model returns the code")

    def test_the_list_prices_the_model_falls_back_to_are_costmodels(self):
        # boxes.malloy: the list prices a target with no price card is priced at (costmodel.LIST_PRICES), numbers
        # cost.malloy reads in the model, held equal here.
        import costmodel
        q = lambda x: "'" + x + "'"  # noqa: E731
        boxes = (history_model.PACKAGE_TEMPLATE / "boxes.malloy").read_text()
        for k, v in costmodel.LIST_PRICES.items():
            self.assertIn(f"{k} is pick c.{k} when slot = 1 else {q(v) if isinstance(v, str) else repr(v)}\n", boxes, k)


class JoinableSources(unittest.TestCase):
    """A person can join any two sources of the history model in a query of their own only when no source breaks
    history_model.FILTER_RULE (history_malloy_test.AdHocJoins asks a real Publisher)."""

    def test_the_checker_finds_a_filter_inside_an_inline_extend_that_feeds_a_query(self):
        bad = "source: a is b extend {\n  where: x = 1\n  join_one: c on c.k = k\n} -> { group_by: x }\n"
        self.assertEqual(history_model.inline_filters(bad), [(2, "a")])
        fine = ("source: named is b extend { where: x = '} -> {' }\n"
                "source: a is named extend { join_one: c on c.k = k } -> {\n  where: x = 1\n"
                "  aggregate: n is count() { where: y }\n}\n")
        self.assertEqual(history_model.inline_filters(fine), [])

    def test_no_model_file_filters_inside_an_inline_extend_that_feeds_a_query(self):
        texts = {f"the {form} model": history_model.model_text(form) for form in ("local", "hosted")}
        texts["cost.malloy.tmpl"] = (history_model.PACKAGE_TEMPLATE / "cost.malloy.tmpl").read_text()
        for name, text in texts.items():
            found = history_model.inline_filters(text)
            self.assertEqual(found, [], f"{name}: {found}. The rule: {history_model.FILTER_RULE}.")
