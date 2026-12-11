#!/usr/bin/env python3
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT
"""Hand corrections to the rows of the recorded optimization app.

The recording (fetch-recording.sh) was trimmed from a longer history, and the
trim dropped rows the kept runs still point at. This script puts back what can
be put back from files in this repository, and nothing else:

  python3 examples/feederwatch-evals/scripts/recording-corrections.py \
      examples/feederwatch-evals/recorded-run/feederwatch-optimization

Every row it adds goes into one new batch file per table,
rows/<table>/1797000000000001__hand_corrections.csv, so the rows the runs wrote
are never edited and the corrections can be read on their own. The batch
number is higher than every batch the runs wrote, so a reader that breaks a tie
on the batch takes the correction. Running it twice changes nothing: each
correction adds only rows that are still missing.

It uses the harness's own row builders (skills/eval-loop/scripts: set_store.py
builds a case or key row from the set, record.py hashes it), read only, so a
rebuilt row is byte for byte the row the harness would write. Standard library
only. Then rebuild the app (recorded-run/README.md, "Corrections made by
hand").
"""
from __future__ import annotations

import argparse
import csv
import datetime
import json
import pathlib
import sys

HERE = pathlib.Path(__file__).resolve().parent
REPO = HERE.parents[2]
sys.path.insert(0, str(REPO / "skills" / "eval-loop" / "scripts"))
import record  # noqa: E402
import set_store  # noqa: E402

# Newer than every batch the recorded runs wrote (the newest is 1796919822900692).
PART = "1797000000000001"
BATCH = f"{PART}__hand_corrections.csv"
DEFAULT_SET = HERE.parent / "quality"


def read(pkg: pathlib.Path, table: str) -> list[dict]:
    rows = []
    for f in sorted((pkg / "rows" / table).glob("*.csv")):
        with f.open(newline="") as fh:
            rows += [dict(r, _file=f.name) for r in csv.DictReader(fh)]
    return rows


def add(pkg: pathlib.Path, table: str, rows: list[dict]) -> None:
    """Append rows to this table's corrections batch."""
    if not rows:
        return
    path = pkg / "rows" / table / BATCH
    have = []
    if path.is_file():
        with path.open(newline="") as fh:
            have = list(csv.DictReader(fh))
    record.write_csv(path, record.columns(table), have + rows)


def when(ts: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(ts.replace("Z", "+00:00"))


def first_listed(pkg: pathlib.Path, column: str) -> dict[str, tuple[str, str]]:
    """content hash -> (workflow run, time) of the first stored set version
    whose members name it in `column` (case_sha or golden_sha)."""
    versions = {v["set_sha"]: (v["at"], v["workflow_run_id"]) for v in read(pkg, "set_version")}
    out: dict[str, tuple[str, str]] = {}
    for m in read(pkg, "set_member"):
        at, wf = versions[m["set_sha"]]
        sha = m.get(column) or ""
        if sha and (sha not in out or at < out[sha][1]):
            out[sha] = (wf, at)
    return out


def restore_measured_cases(pkg: pathlib.Path, set_dir: pathlib.Path) -> list[str]:
    """What was wrong: 47 of the 88 questions the two sets measured had no
    `case` row with the content the run measured (set_member.case_sha). 35
    (the questions written on 2026-12-09) had no case row at all, so the app
    showed their id and "This question is not in the set". 12 had only older
    content: the newest row, a hand-made resplit of 2026-12-09
    (`resplit-2026-12-09`), still put 11 holdout questions in the working
    group. The rows the runs wrote were in a batch the recording's trim
    deleted (commit 0ae95462a).

    Where the value comes from: quality/cases.jsonl and quality/held-out/,
    through set_store.case_row, the function record.py stores a case with.
    A row is written only if its content hash equals the case_sha a
    set_member row names. Its revision is one above the question's newest
    stored row (1 when there is none), so readers that take the newest
    revision read what was measured. Its workflow run and time are those of
    the first set version that lists it."""
    first = first_listed(pkg, "case_sha")
    stored = read(pkg, "case")
    have = {r["content_sha"] for r in stored}
    top: dict[str, int] = {}
    for r in stored:
        top[r["qid"]] = max(top.get(r["qid"], 0), int(r["revision"] or 0))
    members = read(pkg, "set_member")
    target = {m["qid"]: m["target"] for m in members}
    wanted = {m["case_sha"]: m["qid"] for m in members if m["case_sha"] not in have}
    out, done = [], []
    for c in set_store.read_cases(set_dir):
        # The hash leaves out target, run and time (record.CONTENT_SKIP).
        row = set_store.case_row(c, target.get(c["qid"], ""), "", "")
        sha = record.content_sha(row)
        if sha not in wanted:
            continue
        wf, at = first[sha]
        row.update(workflow_run_id=wf, at=at,
                   revision=top[c["qid"]] + 1 if c["qid"] in top else row["revision"])
        out.append(record.check_row("case", row))
        done.append(f"case {c['qid']}: revision {row['revision']}, split {row['split']}")
        del wanted[sha]
    add(pkg, "case", out)
    return done + [f"CANNOT: case {q}: no question in {set_dir} has the content {s[:12]} the set measured"
                   for s, q in wanted.items()]


def restore_measured_keys(pkg: pathlib.Path, set_dir: pathlib.Path) -> list[str]:
    """What was wrong: 38 questions had no `golden` row with the key the run
    scored against (set_member.golden_sha): the 35 questions written on
    2026-12-09, and three keys repaired to revision 2 in run
    261210015512_ab8149 (top-species-birds-2023, top-species-checklists-2023,
    widespread-species-2023), which the app showed at revision 1, the key
    those answers were NOT scored against. Same cause as the cases.

    Where the value comes from: the set's key and its derivation record
    (quality/gold/, quality/held-out/gold/), through set_store.golden_row. A
    row is written only if its content hash equals the golden_sha a
    set_member row names, at the revision the set gives it (the one the
    answers' golden_revision names). If another key is stored at that
    revision, it is not written and is listed as not correctable."""
    first = first_listed(pkg, "golden_sha")
    stored = read(pkg, "golden")
    have = {r["content_sha"] for r in stored}
    taken = {(r["qid"], r["revision"]) for r in stored}
    members = read(pkg, "set_member")
    wanted = {m["golden_sha"]: m for m in members if m["golden_sha"] and m["golden_sha"] not in have}
    out, done = [], []
    for c in set_store.read_cases(set_dir):
        rec_path = set_store.ledger.gold_record(set_dir, c["qid"])
        rec = json.loads(rec_path.read_text()) if rec_path.is_file() else None
        row = set_store.golden_row(c, rec, "", "", "")
        if row is None:
            continue
        m = next((m for m in wanted.values() if m["qid"] == c["qid"]), None)
        if m is None:
            continue
        row["target"] = m["target"]
        sha = record.content_sha(row)
        if sha not in wanted:
            continue
        if (c["qid"], str(row["revision"])) in taken:
            done.append(f"CANNOT: golden {c['qid']}: revision {row['revision']} is already stored with other content")
            del wanted[sha]
            continue
        wf, at = first[sha]
        row.update(workflow_run_id=wf, at=at)
        out.append(record.check_row("golden", row))
        done.append(f"golden {c['qid']}: revision {row['revision']}, {row['status']}")
        del wanted[sha]
    add(pkg, "golden", out)
    return done + [f"CANNOT: golden {m['qid']}: no key in {set_dir} has the content {s[:12]} the set measured"
                   for s, m in wanted.items()]


def mark_voided_reruns(pkg: pathlib.Path) -> list[str]:
    """What was wrong: in workflow run 261210152943_6f55a8, steps 10 to 12
    are the first three base reruns, which answered against the candidate
    and were voided by hand (recorded-run/README.md, "One fix along the way";
    runs/261210152943_6f55a8/notes/261210152943_6f55a8_c1.md). Their step
    rows still named the measurement ids that the redone reruns (steps 16 to
    18) took over, and ended `done`, so the app showed each base rerun twice
    and linked the voided ones to the redone answers.

    How it is found: a step that names a measurement and ended `done` before
    that measurement started cannot be that measurement. (A step that ended
    `stopped`, such as 6875a5's step 12, which exited 1 and was retried, is
    already right and is left alone.) Its correction keeps the
    row's time, label and seq, drops the measurement id, and ends it
    `stopped` with the reason from the run's notes. A later step with the
    same label that ended `done` then reads as a retry."""
    starts = {m["run_id"]: m["started_at"] for m in read(pkg, "measurement")}
    steps = read(pkg, "step")
    ours = {(s["workflow_run_id"], s["seq"], s["event"]) for s in steps if s["_file"] == BATCH}
    ended = {(s["workflow_run_id"], s["seq"]): s for s in steps if s["event"] == "ended" and s["_file"] != BATCH}
    bad = {k for k, s in ended.items()
           if s.get("status") == "done" and s.get("run_id") in starts
           and when(s["at"]) < when(starts[s["run_id"]])}
    out, done = [], []
    for s in steps:
        k = (s["workflow_run_id"], s["seq"])
        if k not in bad or s["_file"] == BATCH or (s["workflow_run_id"], s["seq"], s["event"]) in ours:
            continue
        row = {c: s.get(c, "") for c in record.columns("step")[1:]}
        row["run_id"] = ""
        if s["event"] == "ended":
            row.update(status="stopped", reason="voided by hand: it answered against the candidate, not the base")
        out.append(record.check_row("step", row))
        done.append(f"step {s['workflow_run_id']} #{s['seq']} {s['event']}: was {s['run_id']}, now no measurement"
                    + (", stopped" if s["event"] == "ended" else ""))
    add(pkg, "step", out)
    return done


CORRECTIONS = (restore_measured_cases, restore_measured_keys, mark_voided_reruns)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("package", type=pathlib.Path, help="the app's package folder (it holds rows/)")
    ap.add_argument("--set", type=pathlib.Path, default=DEFAULT_SET,
                    help="the eval set the rows come from (default: the quality set beside this script)")
    a = ap.parse_args(argv)
    if not (a.package / "rows").is_dir():
        raise SystemExit(f"Invalid package {a.package}: expected a folder with rows/ in it. "
                         f"Fix: pass recorded-run/feederwatch-optimization.")
    changed = 0
    for fix in CORRECTIONS:
        args = (a.package,) if fix is mark_voided_reruns else (a.package, a.set)
        lines = fix(*args)
        changed += sum(1 for l in lines if not l.startswith("CANNOT"))
        print(f"# {fix.__name__}: {sum(1 for l in lines if not l.startswith('CANNOT'))} row(s) added")
        for l in lines:
            print(f"  {l}")
    print(f"# {changed} row(s) added in all" if changed else "# nothing to change")
    return 0


if __name__ == "__main__":
    sys.exit(main())
