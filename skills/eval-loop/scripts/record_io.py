"""The record's rows: checked, named, written as CSV batches, and read back from CSV, JSON or a local store's
Parquet files. The tables they are rows of are record_schema.py's. Stdlib only; Parquet needs DuckDB.
"""
from __future__ import annotations

import base64
import csv
import datetime
import hashlib
import io
import json
import os
import pathlib
import re
import subprocess
import sys

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__
from record_schema import (  # noqa: E402
    KIND_CODE, LOAD_KEYS, MERGED_AWAY, MERGED_INTO, PREFIX, RECORD_SCHEMA_VERSION, ROW_KINDS, SCHEMA, as_kind,
    as_stored, columns, diff_withheld, kind_of, record_tables, table_columns)
from refusals import NoDuckDB, Refused  # noqa: E402

# A golden's record_json holds its truth rows, uncapped: a long list key goes
# past csv's default 131,072 characters. Every reader of the record's CSVs
# (pull_set.py, and history_model.py through it) imports this module.
csv.field_size_limit(sys.maxsize)

NAME = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


def slug(s: str) -> str:
    return re.sub(r"[^a-z0-9_]+", "_", str(s).lower()).strip("_")


def utcnow() -> datetime.datetime:
    return datetime.datetime.now(datetime.timezone.utc)


def now() -> str:
    return utcnow().isoformat(timespec="seconds")


def digests(path: pathlib.Path) -> tuple[str, str]:
    sha, md5 = hashlib.sha256(), hashlib.md5()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            sha.update(chunk)
            md5.update(chunk)
    return sha.hexdigest(), base64.b64encode(md5.digest()).decode()


def check_row(table: str, row: dict, stored: bool = False) -> dict:
    """Refuse a value outside a column's allowed set; fill `key`. `stored`: `table` names a stored table, not a
    kind of the same name."""
    keys, cols = SCHEMA[table] if stored else kind_of(table)
    for c, _, allowed in cols:
        v = row.get(c)
        if allowed is not None and v not in (None, "") and v not in allowed:
            raise SystemExit(f"Invalid {table}.{c}: expected one of {', '.join(a for a in allowed if a)}, "
                             f"got {v!r}. Fix: use one of the allowed values.")
    for k in keys:
        if row.get(k) in (None, ""):
            raise SystemExit(f"Missing {table}.{k}: it is part of the key.")
    row["key"] = "|".join(str(row[k]) for k in keys)
    if table in CONTENT_TABLES:
        row["content_sha"] = content_sha(row)
        row["key"] += "|" + row["content_sha"][:16]
    return row


# The eval set's revisioned tables carry a hash of their content, in their
# key too: two rows of one question at one revision with different content
# then stay two rows in a keyed table, and a review names the content it saw.
CONTENT_TABLES = ("case", "golden")
CONTENT_SKIP = ("at", "workflow_run_id", "revision", "key", "batch", "content_sha", "target")


def content_sha(row: dict) -> str:
    norm = {k: ("true" if v is True else "false" if v is False else "" if v is None else str(v))
            for k, v in row.items() if k not in CONTENT_SKIP}
    return hashlib.sha256(json.dumps(norm, sort_keys=True).encode()).hexdigest()


def table_name(table: str, batch: str, stored: bool = False) -> str:
    """A batch's file name, without its suffix. A kind of a shared table (ROW_KINDS) is written in that table's
    batches, its own mark (KIND_CODE) first; `stored`: `table` names the stored table, not a kind."""
    if table in ROW_KINDS and not stored:
        table, batch = MERGED_INTO[table], f"{KIND_CODE[table]}_{batch}"
    name = f"{PREFIX}{table}__{slug(batch)}"
    if not NAME.match(name):
        raise SystemExit(f"Table name {name!r} is {len(name)} characters, over 63, or not a plain name.")
    return name


# Loading in batches (`R begin --origin hosted`). Each verb still writes its
# own CSV, one per batch, which every local reader uses; but it prints no load
# line. `R flush`, once a turn, prints what to load: each table's batches
# merged into one table per flush. A hosted load
# takes about 13 seconds a table, so this cuts a run's loading by the number of
# batches merged.
BATCHING = ".batching"   # in <out>: present when loads wait for R flush
WRITTEN = ".written"     # every batch CSV written, in order
FLUSHED = ".flushed"     # every batch CSV R flush has printed


# A strict write refuses a row whose columns differ from the table's: a
# column it lacks, or one the table does not have. Without it a missing column is null and an unknown
# one is dropped without a word, so a misspelt column name loses its value:
# R_REFUSE_UNKNOWN_COLUMNS=1 refuses an unknown column in every write
# (record_test sets it), while a writer may still leave a column out.
REFUSE_UNKNOWN_COLUMNS = "R_REFUSE_UNKNOWN_COLUMNS"


def row_mismatch(fields: list[str], row: dict) -> str | None:
    """Why `row` does not have exactly `fields`, or None."""
    extra, missing = sorted(set(row) - set(fields)), sorted(set(fields) - set(row))
    if not (extra or missing):
        return None
    return "; ".join(x for x in (f"not a column: {', '.join(extra)}" if extra else "",
                                 f"missing: {', '.join(missing)}" if missing else "") if x)


def write_csv(path: pathlib.Path, fields: list[str], rows: list[dict], strict: bool = False) -> None:
    if strict:
        for i, r in enumerate(rows):
            why = row_mismatch(fields, r)
            if why:
                raise SystemExit(f"Invalid row {i + 1} of {path.name}: {why}. Expected exactly the columns "
                                 f"{', '.join(fields)}. Fix: write every column, null where unknown, "
                                 f"and no other.")
    # Written beside it, then renamed over it: a run killed mid-write leaves
    # the old file whole, never a half batch that reads as complete.
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with tmp.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
            w.writeheader()
            for r in rows:
                w.writerow({k: ("true" if v is True else "false" if v is False else v) for k, v in r.items()})
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def load_line(path: pathlib.Path, table: str, rows: int) -> str:
    sha, md5 = digests(path)
    return json.dumps({"table": path.stem, "dir": str(path.parent), "filename": path.name,
                       "size_bytes": path.stat().st_size, "sha256": sha, "content_md5": md5, "rows": rows,
                       "keyed_table": record_tables("hosted")[table][2], "load_key": list(LOAD_KEYS[table])})


def shipped(out: pathlib.Path) -> set[str]:
    """The batch files a push loaded or a flush printed."""
    names: set[str] = set()
    for f, cut in ((out / ".loaded", True), (out / FLUSHED, False)):
        if f.is_file():
            names |= {(l.split("\t")[0] if cut else l) for l in f.read_text().splitlines() if l.strip()}
    return names


# What `write` adds to the name of a batch written again after it was loaded.
REWRITE_MARK = re.compile(r"(?:_w\d+)+$")


def write(out: pathlib.Path, table: str, batch: str, rows: list[dict], strict: bool = False,
          stored: bool = False) -> None:
    """Write one batch of `table`'s rows. `strict` refuses a row that lacks
    one of the table's columns or has one it does not; otherwise a missing
    column is null, and an unknown one is dropped unless the environment
    sets REFUSE_UNKNOWN_COLUMNS to 1. A row whose diff a resume left out is
    never written, whoever writes it (record_schema.diff_withheld)."""
    rows = [r for r in rows if not diff_withheld(table, r)]
    if not rows:
        return
    # `stored`: the rows are already as their stored table holds them (write_stored).
    kind = table if table in ROW_KINDS and not stored else None
    if kind:
        table, batch = MERGED_INTO[kind], f"{KIND_CODE[kind]}_{batch}"
    name = table_name(table, batch, stored=True)
    if strict or os.environ.get(REFUSE_UNKNOWN_COLUMNS) == "1":
        for i, r in enumerate(rows):
            fields = (columns(kind) if kind else table_columns(table))[1:]
            # Not strict: only a column the table lacks is refused.
            why = row_mismatch(fields, r if strict else {**dict.fromkeys(fields), **r})
            if why:
                raise SystemExit(f"Invalid {kind or table} row {i + 1} in batch {batch}: {why}. Fix: write every "
                                 f"column of record_schema.SCHEMA[{kind or table!r}], null where unknown, and no other.")
    rows = ([as_stored(kind, check_row(kind, dict(r))) for r in rows] if kind
            else [check_row(table, dict(r), stored=True) for r in rows])
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{name}.csv"
    if path.is_file() and path.name in shipped(out):
        tmp = out / f".{name}.new"
        write_csv(tmp, table_columns(table), rows)
        if tmp.read_bytes() == path.read_bytes():
            tmp.unlink()
            return
        # Counted from the batch's own name: a rewrite of `<batch>_w2` is `<batch>_w3`. Added to the rewrite's
        # name it would be `_w2_w2`, and a few rewrites later no table can be named that.
        batch, n = REWRITE_MARK.sub("", batch), 2
        while (out / f"{table_name(table, f'{batch}_w{n}', stored=True)}.csv").exists():
            n += 1
        name = table_name(table, f"{batch}_w{n}", stored=True)
        path = out / f"{name}.csv"
        tmp.rename(path)
    else:
        write_csv(path, table_columns(table), rows)
    with (out / WRITTEN).open("a") as f:
        f.write(path.name + "\n")
    if (out / BATCHING).exists():
        print(f"# {name}: written; R flush prints it to load", file=sys.stderr)
        return
    print(load_line(path, table, len(rows)), flush=True)


def write_stored(out: pathlib.Path, table: str, batch: str, rows: list[dict]) -> None:
    """Write a stored table's batch whose rows are already as stored (a shared table's file written again whole,
    each kind's row as its kind wrote it): each row is checked as its table, not as a kind."""
    write(out, table, batch, [{k: v for k, v in r.items() if k != "key"} for r in rows], stored=True)


def host_of(url: str | None) -> str | None:
    """The host a run's Publisher answered on, `localhost:4000` or a hostname."""
    import urllib.parse
    return urllib.parse.urlparse(url).netloc or None if url else None


# ---------------------------------------------------------------- reading stored rows
# `R begin --resume` and a check whose run folders are gone read the run's
# own rows, never table names: the facts are columns. A folder of rows is any
# of: R's out folder (`opt_<table>__<batch>.csv`), a local store
# (`<table>.parquet`, read with DuckDB), the files `pull_set.py --answers` wrote,
# or one file a table (`<table>.jsonl`, or `<table>.json` holding a list).

class OlderRecord(SystemExit):
    """A record (a folder of batches, or a store) written by a loop of an older record shape."""


def table_of(f: pathlib.Path) -> str | None:
    """The stored table a batch or a store's file holds; None for a file that is not one. A file of a table an
    older record shape had, which is now a kind of a shared table (ROW_KINDS), is refused: an older loop wrote it,
    and its rows would be read by no one."""
    stem = f.stem
    if stem.startswith(PREFIX) and "__" in stem:
        t = stem[len(PREFIX):].split("__", 1)[0]
    elif f.suffix in (".jsonl", ".json", ".parquet"):
        t = stem
    else:
        return None
    if t in MERGED_AWAY:
        raise OlderRecord(f"Invalid record: {f} holds `{t}` rows as a table of its own, which an older loop wrote. "
                          f"This loop stores them as columns of {MERGED_AWAY[t]} (record shape "
                          f"{RECORD_SCHEMA_VERSION}) and never reads that file. Fix: start a new record (a new local "
                          f"store, or the hosted tables loaded empty), and run the loop again.")
    if t in ROW_KINDS and t not in SCHEMA:
        raise OlderRecord(f"Invalid record: {f} holds `{t}` rows as a table of its own, which an older loop wrote "
                          f"(an older record shape). This loop stores them in {MERGED_INTO[t]} "
                          f"(record shape {RECORD_SCHEMA_VERSION}) and never reads that file. Fix: start a new record "
                          f"(a new local store, or the hosted tables loaded empty), and run the loop again.")
    return t if t in SCHEMA else None


def name_order(f: pathlib.Path) -> list:
    """A file's place in name order, with each run of digits compared as a
    number: a batch's tenth rewrite (`_row10`, `_w10`) comes after its
    ninth, where plain text order put it before."""
    return [int(x) if x.isdigit() else x for x in re.split(r"(\d+)", str(f))]


def read_rows(rows_dir: pathlib.Path, table: str, **where: str) -> list[dict]:
    """One table's rows in a folder of rows, one per key (the last read
    wins: a stored table first, then a nested folder's files, then the
    folder's own batches, each in name order, and a later batch holds the
    later row), kept where every `where` column equals its value.
    A Parquet file is a local store's table, or batches R flush merged for a
    load (`load/opt_<table>__<batch>.parquet`). A kind (ROW_KINDS) is read from
    the table it is stored in, as its kind holds it."""
    if table in ROW_KINDS:
        rows = (as_kind(table, r) for r in stored_rows_of(rows_dir, MERGED_INTO[table], from_table=table))
        return [r for r in rows if all(r.get(c) == v for c, v in where.items())]
    return stored_rows_of(rows_dir, table, **where)


# Rows already parsed, by path: the digest of the bytes they were parsed from, and the rows. A verb reads the same
# batches hundreds of times. The rule that keeps a row from being stale: every read reads the file's bytes, and only
# the parse of identical bytes is reused. A change time and a size cannot say that: two writes in one tick of the
# file system's clock can share both, and this process is not the only writer. The rows here are never handed out;
# a caller gets copies.
_PARSED: dict[str, tuple[bytes, list[dict]]] = {}

# The stored table each file name holds (table_of): it depends on the name alone.
_TABLE_OF_NAME: dict[str, str | None] = {}


def file_rows(f: pathlib.Path, table: str) -> list[dict]:
    """A file's rows, every value text. Shared between calls: copy a row before handing it out."""
    data = f.read_bytes()
    digest = hashlib.sha256(data).digest()
    got = _PARSED.get(str(f))
    if got and got[0] == digest:
        return got[1]
    if f.suffix == ".parquet":
        rows = parquet_rows(f)
        # DuckDB opened the file itself. Written again since, the rows may not be those of `data`: keep nothing.
        if hashlib.sha256(f.read_bytes()).digest() != digest:
            return rows
    else:
        # As a file opened for text reads it: a CSV keeps the line ends inside its values.
        text = io.TextIOWrapper(io.BytesIO(data), newline="" if f.suffix == ".csv" else None)
        if f.suffix == ".csv":
            rows = list(csv.DictReader(text))
        elif f.suffix == ".jsonl":
            rows = [json.loads(l) for l in text.read().splitlines() if l.strip()]
        else:
            held = json.loads(text.read())
            rows = held if isinstance(held, list) else held.get("rows") or []
    rows = [{k: ("" if v is None else ("true" if v is True else "false" if v is False else str(v)))
             for k, v in r.items()} for r in rows]
    if f.suffix in (".jsonl", ".json"):
        stamps = [c for c, t, _ in SCHEMA[table][1] if t == "timestamp"]
        for r in rows:
            for c in stamps:
                # A row fetched through the history model says a timestamp as "2026-12-14T15:07:23.000Z"; the
                # store says the same instant as "2026-12-14T15:07:23+00:00" (parquet_rows). One form.
                if r.get(c):
                    try:
                        r[c] = datetime.datetime.fromisoformat(r[c].replace("Z", "+00:00")).astimezone(
                            datetime.timezone.utc).isoformat()
                    except ValueError:
                        pass
    _PARSED[str(f)] = (digest, rows)
    return rows


def table_files(rows_dir: pathlib.Path, table: str) -> list[pathlib.Path]:
    """The files under a folder of rows that hold `table`, the last to win last. The folder is listed on every
    call: another process may have added a batch."""
    files = []
    for folder, _, names in os.walk(rows_dir):
        for name in names:
            if name.startswith(".") or not name.endswith((".csv", ".jsonl", ".json", ".parquet")):
                continue
            if name not in _TABLE_OF_NAME:
                _TABLE_OF_NAME[name] = table_of(pathlib.Path(folder, name))  # raises, every time, on an older record
            if _TABLE_OF_NAME[name] == table:
                files.append(pathlib.Path(folder, name))
    # A stored table first; then a nested folder's files (a fetched snapshot, a flush's merge) before the folder's
    # own batches, which are newer; name order within each.
    return sorted((f for f in files if f.is_file()),
                  key=lambda f: (f.stem != table, f.parent == rows_dir, name_order(f)))


def stored_rows_of(rows_dir: pathlib.Path, table: str, **where: str) -> list[dict]:
    """read_rows of a stored table, as the table holds them (a shared table's rows of every kind)."""
    keys = SCHEMA[table][0]
    out: dict[tuple, dict] = {}
    for f in table_files(rows_dir, table):
        for r in file_rows(f, table):
            if all(r.get(c) == v for c, v in where.items()):
                k = tuple(r.get(c) for c in keys) + ((r.get("revision"),) if "revision" in r else ())
                out.pop(k, None)
                out[k] = r
    return [dict(r) for r in out.values()]


def duckdb_command() -> list[str]:
    """The command that runs DuckDB SQL from its input: `duckdb` where there is one (a laptop), else `uv run
    --with duckdb`. Parquet needs DuckDB to write and to read, so with neither it refuses."""
    import shutil
    if shutil.which("duckdb"):
        return ["duckdb", "-batch", "-bail"]
    if shutil.which("uv"):
        return ["uv", "run", "-q", "--with", "duckdb", "python3", "-c",
                "import duckdb, sys; duckdb.connect().execute(sys.stdin.read())"]
    raise NoDuckDB("the stored record is Parquet, and neither the `duckdb` command nor `uv` is on PATH, so "
                   "it cannot be written or read.",
                   "install the DuckDB CLI (https://duckdb.org/docs/installation), or uv, which runs DuckDB "
                   "from Python")


def duckdb(sql: str) -> None:
    """Run DuckDB SQL (duckdb_command)."""
    argv = duckdb_command()
    r = subprocess.run(argv, input=sql, capture_output=True, text=True)
    if r.returncode != 0:
        raise OSError(f"DuckDB failed: {(r.stderr or r.stdout).strip()[-600:]}")


def sql_text(s: str) -> str:
    return "'" + str(s).replace("'", "''") + "'"


def parquet_rows(path: pathlib.Path) -> list[dict]:
    """A stored Parquet file's rows as record.py's CSVs hold them: every value
    text, null as "", a boolean as true or false, a timestamp in ISO form, UTC."""
    import tempfile
    table = path.stem
    types = {c: t for c, t, _ in SCHEMA[table][1]} if table in SCHEMA else {}
    with tempfile.TemporaryDirectory() as d:
        out = pathlib.Path(d) / "rows.json"
        duckdb(f"set TimeZone = 'UTC';\ncopy (select * from read_parquet({sql_text(path)})) "
               f"to {sql_text(out)} (format json);\n")
        raw = [json.loads(l) for l in out.read_text().splitlines() if l.strip()] if out.is_file() else []
    rows = []
    for r in raw:
        row = {}
        for k, v in r.items():
            if v is None:
                row[k] = ""
            elif isinstance(v, bool):
                row[k] = "true" if v else "false"
            elif types.get(k) == "timestamp":
                row[k] = datetime.datetime.fromisoformat(str(v)).replace(tzinfo=datetime.timezone.utc).isoformat()
            else:
                row[k] = str(v)
        rows.append(row)
    return rows
