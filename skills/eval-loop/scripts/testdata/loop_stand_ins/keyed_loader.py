#!/usr/bin/env python3
"""A stand-in for a host's keyed loader, the command a set's `[storage] append` names (record.py, "storage").
Stdlib and the `duckdb` command only.

  append = "python3 keyed_loader.py --store <folder> {database} {table} {parquet} --key {key}"

It keeps the rules a host's loader keeps, and refuses (exit 1, nothing written) what a host refuses:

- the table must exist already: its columns were fixed when somebody made it, never by a load;
- a column the table does not have is refused, and named;
- every row must hold its key: a missing or null key column is refused;
- the rows merge by key: a stored row of the same key is replaced, a column the file lacks is null.

The store is one Parquet file a table, `<folder>/<table>.parquet`, which record.local.malloy reads, so a Publisher
serving the history package reads each table as the load left it. An empty file of that kind is a table somebody
made (record.local_load with no batches makes one for each table of the record).
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import subprocess
import sys


def duck(sql: str) -> list[dict]:
    """Run one statement: a query's rows, or [] for a statement that returns none."""
    r = subprocess.run(["duckdb", "-json", "-bail", "-c", sql], capture_output=True, text=True)
    if r.returncode != 0:
        raise SystemExit(f"duckdb: {(r.stderr or r.stdout).strip()[-800:]}")
    return json.loads(r.stdout) if r.stdout.strip() else []


def text(s: object) -> str:
    return "'" + str(s).replace("'", "''") + "'"


def ident(s: str) -> str:
    return '"' + s.replace('"', '""') + '"'


def columns(parquet: pathlib.Path) -> dict[str, str]:
    """{column: its type} of a Parquet file."""
    return {r["column_name"]: r["column_type"] for r in
            duck(f"select column_name, column_type from (describe select * from read_parquet({text(parquet)}))")}


def refusal(table: str, stored: pathlib.Path, new: pathlib.Path, key: list[str]) -> str | None:
    """Why this load is refused, or None."""
    if not stored.is_file():
        return f"table {table} does not exist. Fix: make it first, with every column of the record"
    have, got = columns(stored), columns(new)
    unknown = sorted(set(got) - set(have))
    if unknown:
        return f"table {table} has no column {', '.join(unknown)}. Fix: add the column to the table, then load again"
    lacks = [k for k in key if k not in got]
    if lacks:
        return f"the file has no key column {', '.join(lacks)}"
    nulls = duck(f"select count(*) as n from read_parquet({text(new)}) where "
                 + " or ".join(f"{ident(k)} is null" for k in key))[0]["n"]
    return f"{nulls} row(s) have a null key" if nulls else None


def merge(stored: pathlib.Path, new: pathlib.Path, key: list[str]) -> None:
    keys = ", ".join(map(ident, key))
    cols = ", ".join(f"cast({ident(c)} as {t}) as {ident(c)}" for c, t in columns(stored).items())
    tmp = stored.with_name(f".{stored.name}.{os.getpid()}.tmp")
    duck(f"copy (select {cols} from (select *, 0 as __new from read_parquet({text(stored)}) "
         f"union all by name select *, 1 as __new from read_parquet({text(new)})) "
         f"qualify row_number() over (partition by {keys} order by __new desc) = 1) to {text(tmp)} (format parquet)")
    os.replace(tmp, stored)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--store", type=pathlib.Path, required=True)
    ap.add_argument("database")
    ap.add_argument("table", help="<schema>.<table>")
    ap.add_argument("parquet", type=pathlib.Path)
    ap.add_argument("--key", required=True, help="the key columns, comma-separated")
    a = ap.parse_args(argv)
    stored, key = a.store / f"{a.table.rsplit('.', 1)[-1]}.parquet", a.key.split(",")
    why = refusal(a.table, stored, a.parquet, key)
    if why:
        print(f"refused: {why}", file=sys.stderr)
        return 1
    merge(stored, a.parquet, key)
    return 0


if __name__ == "__main__":
    sys.exit(main())
