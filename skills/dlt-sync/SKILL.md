---
name: dlt-sync
description: Use to build a dlt sync, check its output against a hosted sync runner's load rules, and load it into a local DuckLake through Publisher to read it in Malloy.
---
<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# dlt sync

Build a dlt source on your machine, check it against the load rules of a hosted sync runner, and load it into a local DuckLake through Publisher to read it in Malloy. One script runs the loop: `check` pulls and type-checks a source with no server, and `run` pulls it and commits each range through Publisher's admin API. `<skill>` below is the directory this skill is installed in.

The script applies the output rules of Publisher's builder: the hosted ingest path in `docs/ingest-design.md`, which a later release adds. That builder will run only a built-in or an operator-installed source, never one of yours from a package, so `run` is the permanent path for a source you own, and a sync that names a built-in or an installed source will take the table over.

## The workflow

1. Write the source (**Writing a stream the dlt way**).
2. `check` it. No Publisher, no Docker.
3. Start the stack and `run` it (**Run it**). The first run creates a table per stream.
4. Declare a model over the tables (**Read it in Malloy**) and query it.

## Check it

The script needs `uv`, or Python 3.11 or newer with `dlt==1.33.0` and `pyarrow==26.0.1`, which runs file sources only: a built-in needs the other pins in the script's header, so run those with `uv`. Run it with `uv run <skill>/scripts/dlt_sync.py ...`, which reads the pins from the script's header and their hashes from `scripts/dlt_sync.py.lock`.

```bash
uv run <skill>/scripts/dlt_sync.py check <skill>/assets/example_source.py:shop
uv run <skill>/scripts/dlt_sync.py check example_source.py:shop --streams orders --start 2025-01-01T00:00:00Z --end 2025-01-05T00:00:00Z
uv run <skill>/scripts/dlt_sync.py check example_source.py:shop --type orders.customer=number   # reproduce a mismatch against a declared type
```

`check` plans each stream from its hints, pulls its ranges, stages them under the declared types and type-checks the result, in a temporary directory. It loads nothing and opens no connection to Publisher or a catalog. For each stream it prints the types it inferred (`stream orders: types id number, ...`), the mode, key, cursor and ranges, each range's rows, the staged columns and a few sample rows. A failure prints `error: stream <name>: <CODE>: <text>`, the cause and its fix, and the exit code is 1. It reaches only public addresses, as a build runner does (`--network public`, the default); a source that reads loopback or a private address, such as a mock on your machine or an internal host, needs `--network any`. Link-local and cloud metadata addresses are refused under both.

- `<file.py>:<source>` names your file and the `@dlt.source` in it; `builtin:stripe`, `builtin:github` and `builtin:url` are the skill's own sources (`references/builtin-sources.md` has their settings, secrets and streams). `builtin:url` reads one file over `https` (an `http` address is refused) as one stream, `file`, in replace mode with no key or cursor, so it cannot show an incremental build. In `check` and `run` the source's settings and secrets come from dlt's config (`.dlt/config.toml` and `.dlt/secrets.toml` next to the file, or `SOURCES__<NAME>__<KEY>` variables; for a `builtin:` source, in the directory you run from, never the skill's); under Publisher's builder, as a sync, they will come only from the sync's `settings` and `secrets`, and a source's own `.dlt/` will never be read, so a source that passes `check` on a `.dlt/` file will need those values in the sync.
- A source declares no types, so `check` infers each stream's from its values and runs the stream again under them. `--type <stream>.<column>=<type>` overrides one column, with `number`, `string`, `boolean`, `date`, `timestamp` or `timestamptz`.
- `--streams a,b` checks some streams. `--start` and `--end` (digits for unix seconds, or ISO 8601 with an offset) narrow the window; without them a merge stream is planned as a first run is, in eight ranges from 2000-01-01, and a stream that yields no rows in the window has nothing to infer types from.

## Run it

Three commands: Postgres for the catalog, Publisher (v0.26.3 or newer; an older release is not tested), and the script. `npx` needs **Node.js 24 or newer**: on an older Node it prints a wall of npm warnings and then `PUBLISHER_UNSUPPORTED_NODE`.

```bash
cp -r <skill>/assets my-sync && cd my-sync          # your own workspace: watch mode mounts models/ in place
docker run -d --name dlt-sync-pg -p 127.0.0.1:5433:5432 -e POSTGRES_PASSWORD=dev postgres:16
PUBLISHER_ADMIN_PORT=4050 \
PUBLISHER_ADMIN_CATALOG_DATABASE="host=127.0.0.1 port=5433 user=postgres password=dev dbname=postgres" \
npx @malloy-publisher/server@latest --config publisher.config.json --watch-env dlt-sync
```

Wait for the `PUBLISHER_READY` line, then, in a second terminal:

```bash
uv run <skill>/scripts/dlt_sync.py run example_source.py:shop     # pull, then commit each range
uv run <skill>/scripts/dlt_sync.py run example_source.py:shop     # again: nothing new loads
uv run <skill>/scripts/dlt_sync.py reset shop                     # drop the sync's tables and kept staged files, to start over
```

`run` takes `check`'s `<file.py>:<source>`, `--streams`, `--start`, `--end` and `--type`, and `--sync` (the sync's name, by default a file source's name; `builtin:<name>` requires it, since every instance of a built-in would otherwise share one sync and its tables). `--admin` (default `http://127.0.0.1:4050/api/v0`) and `--catalog` (`dlt_sync`) say where the admin API is; `--api` (`http://127.0.0.1:4000/api/v0`), `--environment` (`dlt-sync`) and `--connection` (`lake`) say where the table is read back from; the connection must be the one over the catalog `--catalog` writes, and `run` refuses one that reads another catalog. The shipped config matches the defaults. A sync is a dlt source and lands as one DuckLake schema; a stream is one resource and lands as one table, `<sync>.<stream>`.

- **No state file.** Before each stream's pull, `run` reads the table: its newest cursor value, capped by the clock for a timestamp (a row stamped in the future never moves it; a number cursor has no cap, so a future value moves the boundary and a run skips what lies between), and its exact row count, in one `sqlQuery`. A merge stream resumes one hour (or the incremental's `lag`, which dlt reads in days for a date cursor) before that value, so a snapshot expiry loses nothing, and a first run, or a table whose cursor column is new, starts at 2000-01-01.
- **One load per range.** Each range commits as its own admin load, a keyed merge with the cursor, or a replace under `maxDeletedRows` taken from the row count. A replace stream whose source now returns nothing empties its table when the table is within the row allowance, a fifth of its rows and never under 100, and is refused over it. A range that fails ends only its stream: the ranges before it stay committed and the next run resumes from them, and the other streams still run. Each load carries an `Idempotency-Key` of `<run>:<stream>:r<range>`, so a resend after a lost reply is answered by the first result and changes nothing. A second `run` of a sync while one is in progress is refused at once (`another run of sync <name> is in progress`, with a `fix:` line to wait and run again); the lock is a file, `<dataPath>/dlt-sync-staging/<sync>/.run.lock`, held for the whole run. `LOAD_BUSY` comes only from loads that overlap, a writer outside this skill.
- **A failure** before any stream prints `error:` and a `fix:` line. A stream's failure prints `stream <name>: <cause> (fix: <fix>)`, then `error: stream <name> stopped at range <n>; the ranges before it stay committed (<code>)`. The exit code is 1 if any stream failed. A failed range's staged Parquet is kept, with the directory printed, for you to inspect; a committed range's is deleted, and `reset` removes the kept files.
- **A key repeated within one range keeps the later row**, as Publisher's loads do: the later file, then the later row of a file, not necessarily the one with the greater cursor. Across ranges the newer row wins. Give each key one row per run when you can.
- **`--type <stream>.<column>=<type>` holds one column to a type**, as it does in `check`: the column's values are converted to it, and a value that does not fit fails the stream `type-mismatch`. Every other field of the stream stays as its values come, so a merge rewrites no other column.
- **Network.** `run` uses `--network any` by default: a source it runs can reach local addresses, everything except link-local and cloud metadata addresses, because `run` itself talks to Publisher on loopback and your own machine has nothing to isolate. `check` keeps `public`. `--network public` limits a source to public addresses and lets `run` reach `--admin` and `--api`. Mind what that means: the exemption is by (address, port) for the whole process, so under `public` a source can reach those two endpoints too, and under `any` a source can call Publisher's unauthenticated admin API (to drop a schema or a catalog, say) and any other service on this machine. The guard is a check on connections made through Python's `socket` module, not a sandbox: code in the source, or a subprocess it starts, is not held by it. Run only sources you trust.

Notes from running it against a released Publisher:

- **Create the table before you publish a model over it.** A package whose `lake.table('<sync>.<stream>')::T` names a table that does not exist answers 424 at publish. The first `run` creates the tables; the model comes after, which is why the shipped `models/lake.malloy` holds only comments.
- **A `managed: true` ducklake connection reads only `main` and its `readableSchemas`**, so give it `"readableSchemas": ["<sync>"]`. The shipped connection is not managed and needs nothing. `run` reads the table back through the connection named by `--environment` and `--connection`, as `"<connection>"."<sync>"."<stream>"`.
- **An admin-only boot** (`--role admin`) binds only the admin port and loads no environment, so it has nothing for `run` to read the table back through. `--role` arrived in 0.26.3. This setup needs no admin-only boot.
- **`sqlQuery` answers timestamps as text**, `2025-01-01 06:00:00+00`, and a count as `"4"`; a load answers its `cursorMax` as ISO, `2025-01-01T06:00:00.000000Z`. `run` reads both. Count rows from `count(*)`, the stats route or a load's `rowCount`, not the admin table read's `rowCount`, which overcounts after a merge that replaces rows or a replace that deletes them.
- **Do not drop and recreate a served table with other types.** The load guards a table's types, but a table recreated with a drifted type refuses the served package at the next load (`MODEL_REFUSED`) until it is republished. `reset` is for starting over, then publish again.

## Read it in Malloy

After the first `run`, declare a source over each table in `models/lake.malloy` and save; watch mode recompiles it. The table is `lake.table('<sync>.<stream>')`, typed with `::T`, the contract the model reads it by:

```malloy
##! experimental.virtual_source
type: OrdersT is { id :: number, customer :: string, status :: string, total :: number, updated_at :: timestamptz }

source: orders is lake.table('shop.orders')::OrdersT extend {
  primary_key: id
  measure: revenue is total.sum()
}
```

`check` prints the types to start from. A type names the columns the model reads, so it may leave a column out: a nested value lands as a JSON column, which `string` cannot declare, so leave it out. A column that later drifts from its type refuses the package at the next load. An ad-hoc `run: lake.table(...)` is refused by the query route, so a source must be declared in the model. Then query it like any source, with `get_context` and `execute_query`, or in the Console at http://localhost:4000. A recompile on save reuses the columns the model already read: after a run that adds or widens a column, call `reload_package` for `models` in the `dlt-sync` environment (or `GET /api/v0/environments/dlt-sync/packages/models?reload=true`).

## Writing a stream the dlt way

Write ordinary dlt. `example_source.py` is a credential-free template with a merge stream and a keyed replace stream. Copy it.

- A **merge** stream needs a `primary_key` and a `dlt.sources.incremental` cursor, with `write_disposition="merge"`. A **replace** stream takes no cursor and an optional key, with `write_disposition="replace"`.
- `check` and `run` set the incremental's window on every range. Read `start_value` and `end_value` in the resource and pass them to your API. dlt drops rows outside the window, `[start_value, end_value)`.
- The cursor's values must be datetimes or ints. dlt refuses a text cursor, so turn it into a datetime in an `add_map`. Use `add_map` as well to lift a nested cursor into a top-level field.
- An int cursor is unix seconds, declared `number`. `check` takes the cursor's type from its `--type`, else from the incremental's `initial_value`: give an int cursor `--type <stream>.<cursor>=number` or `initial_value=0`. `run` takes it from the table, else the same way.
- Give each key one row per run. A key repeated within a range keeps the later row.
- Give each field one type. A field that is a bigint in one row and `"ten"` in another is refused. Column type hints are ignored. A bigint past 2^53 does not fit `number`: declare it `string`.
- dlt cannot stage an Arrow `duration` column (`check` fails `source-error`), and a `timedelta` is not a `number`: yield a duration as seconds, a float. The `url` built-in does, and refuses a value whose double of seconds does not print as exactly the duration in the file.
- Nested values land as JSON text. An Arrow struct, list or map column becomes JSON text too, and a dictionary-encoded column is stored as its plain values.
- Settings and secrets come from dlt's own config. Git-ignore `secrets.toml`. A value only a `@dlt.resource` reads is not a setting of the source and a sync cannot send it: make it a parameter of the source and pass it down.
- Not supported: `merge_key`, the `scd2` and `insert-only` strategies, a dynamic table name, and a dlt transformer. A source with a transformer runs with `--streams` naming the other streams.

`check` applies every rule and names the one broken. `references/contract.md` has the full table and each refusal's cause and fix.

## Why not dlt's `ducklake` destination

It merges differently from Publisher's builder, keeps the `_dlt_*` columns, and writes around the admin API's `loads` route, so it would test none of what the builder will do. This skill commits through the same load primitive the builder will.
