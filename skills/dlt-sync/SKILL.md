---
name: dlt-sync
description: Use to build a dlt sync, test its output the way Credible loads it, and load it into a local DuckLake through Publisher to read it in Malloy.
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# dlt sync

Build a dlt source on your machine and see what Credible would do with its output: whether the Parquet loads, what a merge or a replace does to the table, and whether the next run changes nothing. One script runs the loop. `<skill>` below is the directory this skill is installed in.

The script copies the output rules of Credible's sync runner. Credible never runs your source: to adopt a stream you port it (see **Porting into Credible**).

## Start the stack

Copy the skill's `assets/` into your own workspace and work there. Watch mode mounts `models/` in place, so it must be a directory you own.

```bash
cp -r <skill>/assets my-sync && cd my-sync
docker run -d --name dlt-sync-pg -p 127.0.0.1:5433:5432 -e POSTGRES_PASSWORD=dev postgres:16
PUBLISHER_ADMIN_PORT=4050 \
PUBLISHER_ADMIN_CATALOG_DATABASE="host=127.0.0.1 port=5433 user=postgres password=dev dbname=postgres" \
npx @malloy-publisher/server@latest --config publisher.config.json --watch-env dlt-sync
```

Wait for the `PUBLISHER_READY` line. `npx` needs Node.js 24 or newer; an older Node prints `PUBLISHER_UNSUPPORTED_NODE` and exits. `check` needs no server and no Docker.

The script needs `uv`, or Python 3.11 or newer with `dlt==1.33.0` and `pyarrow==26.0.1`. Run it with `uv run <skill>/scripts/dlt_sync.py ...`, which reads the pins from the script's header.

## The loop

```bash
uv run <skill>/scripts/dlt_sync.py check example_source.py:shop   # no server; prints each stream's spec, columns, rows, sample and load body
uv run <skill>/scripts/dlt_sync.py run example_source.py:shop     # extract, then load each stream
uv run <skill>/scripts/dlt_sync.py run example_source.py:shop     # again: every stream reports "no change"
uv run <skill>/scripts/dlt_sync.py reset shop                     # drop the sync's tables and kept staged files, to start over
```

`<file.py>:<source>` names your file and the `@dlt.source` in it. `check` and `run` take `--sync` (the sync name, default the source's name), `--streams a,b`, `--start` and `--end`. `run` and `reset` take `--admin` (default `http://127.0.0.1:4050/api/v0`) and `--catalog` (default `dlt_sync`).

- A sync is a dlt source and lands as one DuckLake schema. A stream is one resource and lands as one table, `<sync>.<stream>`.
- The tool keeps no state. The table and its newest load in Publisher are the only record. A merge stream's next run starts one hour before the newest load's `cursorMax`, as Credible does, so the window always contains Credible's. The rows it reads twice load idempotently.
- After a `--end` backfill the next run starts one hour before the newest load's `cursorMax`, which is the backfill's newest row; a backfill that changed nothing leaves the old start. `reset` and run again to pull everything.
- A first run, a renamed cursor, or a table with no load starts at 2000-01-01, and the run says why. A run that changes nothing records no load, so the next one starts from the same point.
- A second `run` while one is loading gets `LOAD_BUSY`. Wait and run again.
- A failure prints `error:` and a `fix:` line. Staged Parquet files are deleted after a successful load and kept after a failure that follows staging, for you to inspect; the run prints where, a later run stages fresh files, and `reset` removes the sync's kept files. A failure in one stream does not stop the others, and the exit code is 1 if any failed.

## Writing a stream the dlt way

Write ordinary dlt. `example_source.py` is a credential-free template with a merge stream and a keyed replace stream. Copy it.

- A **merge** stream needs a `primary_key` and a `dlt.sources.incremental` cursor, with `write_disposition="merge"`. A **replace** stream takes no cursor and an optional key, with `write_disposition="replace"`.
- The tool sets the incremental's window on every run. Read `start_value` and `end_value` in the resource and pass them to your API. dlt drops rows outside the window, `[start_value, end_value)`.
- The cursor's values must be datetimes or ints. dlt refuses a text cursor, so turn it into a datetime in an `add_map`. Use `add_map` as well to lift a nested cursor into a top-level field.
- An int cursor is unix seconds. A first run with an int cursor needs `initial_value=0` on the incremental, or `--start` as digits. `initial_value=0` only picks the cursor's type: the window still starts at 2000-01-01.
- Give each key one row per run. A key repeated within a run keeps one of its rows, not necessarily the last.
- Give each field one type. A field that is a bigint in one row and `"ten"` in another is refused. Column type hints are ignored, as in Credible: the type comes from the values.
- Nested values land as a JSON column. An Arrow struct, list or map column becomes one JSON column too, as Credible's url source makes them, and a dictionary-encoded column is stored as its plain values.
- Settings and secrets come from dlt: `.dlt/config.toml` and `.dlt/secrets.toml` next to the source file, or environment variables. Git-ignore `secrets.toml`.
- Not supported: `merge_key`, the `scd2` and `insert-only` strategies, a dynamic table name, and a dlt transformer. A source with a transformer runs with `--streams` naming the other streams.

`check` applies every rule and names the one broken. `references/contract.md` has the full table and each refusal's cause and fix.

## Reading the result in Malloy

The shipped config declares a `ducklake` connection `lake` and a `models` package. After the first `run`, declare a source over the table in `models/lake.malloy` and save. Watch mode recompiles it.

```malloy
source: orders is lake.table('shop.orders')
```

An ad-hoc `run: lake.table(...)` is refused by the query route, so a source must be declared in the model. Then query it like any source, with `get_context` and `execute_query`, or in the Console at http://localhost:4000. A query that names the new source before the recompile finishes answers that the source is undefined: run it again, or call `reload_package`, which answers when it has compiled.

A recompile on save reuses the columns the model already read. After a run that adds or widens a column, call `reload_package` for the `models` package in the `dlt-sync` environment (or `GET /api/v0/environments/dlt-sync/packages/models?reload=true`), which re-reads the table's columns.

## Porting into Credible

What carries over unchanged is the output: the columns, types, keys, cursor and load behavior you tested here. The source does not. Adopting a stream means rewriting it as a source in Credible's sync runner plus a catalog entry for the sync, with the same stream names, keys and cursor. `references/contract.md` lists the rules both sides share and the places they differ.

## Why not dlt's `ducklake` destination

It merges differently from Credible's loads, keeps the `_dlt_*` columns, and writes around the admin API's `loads` route, so it tests none of what Credible does. This skill sends the same `loads` body Credible sends.
