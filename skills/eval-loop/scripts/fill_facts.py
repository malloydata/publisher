#!/usr/bin/env python3
"""Fill a stored record's facts again from its stored rows. Stdlib only. No model call, nothing measured.

  python3 fill_facts.py ROWS [--to FOLDER]

A fact is a number or a state worked out from other stored rows: where a
change stands, which Scorecard counts for a run, a check's questions right on
every try, a run's numbers (boxes/facts.py lists each with the rule that
makes it). R fills them after every command that stores a row. Run this after a rule
changed, or on a record stored before the facts were: every fact is worked
out again by today's rule, and each row's `fact_rules` says the rules and
versions that made it.

ROWS is a record folder. With no --to, R's batch files in it are written
again where they are; a Parquet store (one file a table) cannot be written
that way and is refused. With --to, the whole record is written to FOLDER,
one batch a table, facts filled, and ROWS is left as it is.

ROWS is taken to hold the target's whole record. A hosted run's own out folder
holds its run only: pass --run-only, and the facts that span runs (a kept
change's number across the target, the current search check, ...) are left as
stored and marked pending, never worked out from part of the record.
"""
from __future__ import annotations

import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import pathlib
import sys

import record


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("rows", type=pathlib.Path, help="the record folder")
    ap.add_argument("--to", type=pathlib.Path, default=None, help="write the whole record here, facts filled")
    ap.add_argument("--run-only", action="store_true",
                    help="ROWS holds one run's rows, not the whole record: leave the facts that span runs pending")
    a = ap.parse_args(argv)
    if not a.rows.is_dir():
        print(f"Invalid ROWS {a.rows}: expected a record folder, got no such folder. Fix: name the folder that "
              f"holds the record's rows.", file=sys.stderr)
        return 2
    if a.to is None and any(a.rows.glob("*.parquet")):
        print(f"{a.rows} is a Parquet store: one file a table, which is not written again row by row. Fix: "
              f"python3 fill_facts.py {a.rows} --to <a new folder>, which writes the whole record there.",
              file=sys.stderr)
        return 2
    if a.to is not None and a.to.exists() and any(a.to.iterdir()):
        print(f"Invalid --to {a.to}: expected a new or empty folder, got one that holds files. Fix: name a new "
              f"folder.", file=sys.stderr)
        return 2
    changed = record.fill_facts(a.rows, to=a.to, whole=not a.run_only)
    where = a.to or a.rows
    print(f"facts filled in {where}: " + (", ".join(f"{n} {t} row(s)" for t, n in sorted(changed.items()) if n)
                                           or "nothing to change"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
