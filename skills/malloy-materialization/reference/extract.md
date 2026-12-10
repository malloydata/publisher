<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Extracts: a copy in a managed database, never answered live

An extract copies a query's rows into a managed DuckLake database and answers every read of its target from that copy. It is not a cache: when the copy cannot answer (not built yet, expired, refused) the reader gets a 409, never a live answer.

```malloy
#(extract) into="credible.station_days" freshness.window="1h" freshness.max="1d"
source: station_days is bq.table('my-project.bikes.trips') -> {
  where: start_date ? @2017
  select: start_station_id, start_date, subscriber_type, duration_sec
} extend {
  dimension: start_day is start_date.day   // computed at read over the copy
  measure: trips is count(), ride_minutes is duration_sec.sum() / 60
}
```

The query part (`-> { ... }`) is what is copied; the `extend` block runs over the copy. Every read of `station_days`, its views and measures, reads the copy.

## Choose it on purpose

Prefer `#(materialize)` or `#(rollup)` when the goal is only speed: they keep a live answer as the fallback. Choose an extract when one of these holds, and tell the user it has no live fallback:

- the source's warehouse cannot or must not be written (a read-only role);
- sources on two connections must join: both extracts live in one database, so the join compiles there, where their origins would be refused across connections;
- the data should be answered from the managed database rather than the warehouse (cost, isolation, a slow origin).

What it costs: the copy holds what the connection's account could see when it built, and gates on the target apply per reader over it; readers get 409 until the first build and past `freshness.max`; the copy is fixed at copy time (its types, its text comparisons); nothing may be stored over an extract (a `#(materialize)` or `#(rollup)` over a source that reads it is refused alone, `extract_reader_stored`); another package reads the copy only by its physical table name, which warns `physical-table-read-by-name` and changes with each rebuild, so declare the extract in each package that reads it.

## Rules the load enforces (each of these fails the whole package)

- **A query-shaped target only**: a named `query:`, a `view:`, or a source written as `source: s is ... -> { ... }`. A table-rooted `source: s is conn.table('t') extend {}` fails (`extract-not-query`).
- **Name the columns.** List what you copy; `select: *` copies every column, and one the copy cannot hold refuses that extract (next section). Read the table's columns and native types first (`search_database_schema` with the table's name) so you can leave out or cast the ones below. On BigQuery name the table with its project (`'proj.dataset.table'`, else `extract-table-unqualified`).
- **`into="<managed connection>.<table>"`**, exactly two parts, letters, digits and underscores. A warehouse connection or three parts fails as `extract-into-invalid`; a database the environment does not have, or one still being created, fails as `extract-destination-unconfigured`, naming it. One target per extract; targets compare case-insensitively.
- **Keys**: `into=`, `freshness.window=`, `freshness.max=`, `refresh=`, `watermark=`, `merge_key=` (one column), `lookback=`, `query_metadata.<name>=`. `freshness.fallback=` fails the load: an extract has nothing to fall back to.
- **Gates and givens sit outside the copied part.** On the target source or its extension they apply per caller over the copy, as strictly as live. Inside `-> { ... }`, or on any source it reads, they fail the load (`extract-caller-dependent`).
- **No classified fields.** A query that reads a field with a `#(classification)`, or one derived from it, fails the load (`extract-invalid`): the copy holds columns only, so the class would be lost. Leave it out.
- **Not with `#(materialize)` or a `#(rollup)` on the same definition** (`extract-and-stored`), and not in a notebook.
- **Read a view target as it is.** A query that refines or nests an extracted view, or a refinement of the target the copy cannot answer, fails (`extract-refined`): run `run: <source> -> <view>` as written. A `watermark=` or `merge_key=` must name a column of the copied output (`extract-key-not-output`).
- **Read a target through the model, not raw SQL.** A `.sql()` on the database that names a declared target is refused at compile, and an extract whose own query reads that database through `.sql()` is refused alone (`extract-origin-unsupported`). A `.sql()` on the origin is fine.
- **Origins**: Postgres, BigQuery, Snowflake, DuckDB (package files), SQL Server, a `publisher` proxy, and another extract's target (a chained extract). MySQL, Trino, Databricks, MotherDuck and a managed database's own tables are refused (`extract-origin-unsupported`).

## What the copy can hold

Checked against the origin when the package loads. A finding here refuses that extract alone: its readers get 409 `EXTRACT_REFUSED`, the rest of the package serves, and a reload or republish is needed after the fix (a rerun of the same version keeps it refused). An extract that already has a copy keeps answering from it instead, with the finding on the package's status and a warning.

- **Types.** BigQuery INT64, FLOAT64, NUMERIC, BOOL, DATE, TIMESTAMP, DATETIME (as a timestamp), STRING, ARRAYs and STRUCTs copy. Every other BigQuery type (GEOGRAPHY, BIGNUMERIC, TIME, BYTES, JSON, INTERVAL, ...) is `extract-type-unmapped`, and the message names the cast that fixes it (BIGNUMERIC to NUMERIC, the rest to STRING): leave the column out, or cast it in the query. A `nest:` in the copied output is refused. Snowflake OBJECT and ARRAY are refused; `NUMBER(p,0)` copies as BIGINT and a value past 64 bits fails the build. Timestamps keep microseconds; a build that meets a digit past the microsecond, or an integer past 64 bits, fails (`extract-precision-lost`). A Postgres numeric with no fixed scale (a bare `numeric`, an `avg`, column arithmetic) is refused (`extract-numeric-unconstrained`) until cast to `numeric(p,s)`; `sum`, `min` and `max` of a `numeric(p,s)` copy as they are. The message sometimes names a type as "sql native": read it as the origin's type.
- **Text comparisons.** The copy compares text exactly (case, accents and trailing spaces count). A text column whose origin compares any other way, or whose comparison cannot be read, needs `#(column) compare="exact"` on the copied output, or the extract is refused (`extract-collation-unacknowledged`). Every Snowflake and SQL Server text column needs it; so do Postgres `citext` and computed text. `exact` is the only value.
  ```malloy
  source: priorities is sf.table('DB.SCHEMA.CATEGORIES') -> {
    select:
      category_id is CATEGORY_ID
      #(column) compare="exact"
      pursuit_priority is PURSUIT_PRIORITY
  }
  ```

## Freshness

- `freshness.window="1h"` makes the copy due for a rebuild once it is that old. A host schedules that rebuild; a standalone server rebuilds only when a run is triggered.
- `freshness.max="1d"` is the promise to readers: once the copy is older, every read fails 409 `EXTRACT_EXPIRED` until a newer copy lands. Without it, the last good copy keeps answering while refreshes fail. It must not be shorter than the window, and it is read only from the extract's own line, never inherited.
- Units are a whole number and `s`, `m`, `h`, `d` or `w`.

## Reading it, and proving it answered

- Readers name the target as usual; inside the declaring package, `<connection>.table('<table>')` on the `into=` name reads the copy too.
- An answer from the copy has `servedFrom: "extract"` and `path.servedBy.kind: "extract"`. Its age: MCP `execute_query`'s compact `path.servedBy.dataAsOf` (the oldest copy that answered); the full REST result lists each copy in `path.servedBy.extracts[]` with its `generation` and `dataAsOf`. Check it on the published version, then compare a few rows with a live reader of the same query written without the annotation.
- **409 reasons**: `EXTRACT_AWAITING_BUILD` (no copy yet: wait for the build, retry once), `EXTRACT_EXPIRED` (older than `freshness.max`), `EXTRACT_REFUSED` (refused at load; the message carries the finding). A join of two extracts answers 409 when either side cannot, never half live. A 503 `EXTRACT_CATALOG_UNREADABLE` with `Retry-After` means the database could not be read for a moment: retry. Branch on the reason, not the message.
- **Refining a target at query time.** `run: s -> v + { where: … }` is answered from the copy, but only on an output that is a plain column of the source; a `where:` on a measure or a view-only output, a nest of the view, or the view on an extension of the source answers 400 `EXTRACT_REFINEMENT_REFUSED`, naming what it needs. A view that uses `limit:`, `all()`, `calculate:` or a nest warns `extract-refinement-filters-output`: a refinement filters its stored output, so it can differ from live. For a dashboard filter, make the filtered field a plain output column of the view.
- A query with a `timezone:` other than the build's (UTC unless the extract query sets one) that reads a stored truncation (`start_date.day` copied as a column) is refused 400 `EXTRACT_TIMEZONE_REFUSED`. Grouping by day in the copied query makes a much smaller copy and suits most dashboards; when readers set their own time zones, copy the timestamp and compute the truncation in the `extend`, as the example does.

## Known issue (Publisher 0.23.0)

An origin that cannot describe the extract (a missing table, a project or dataset the connection cannot read) fails the whole package's load, not that extract alone. The message names the cause ("Not found: Table ...", "Project ... is not found"); ignore the source text quoted after it, which is the load's rewrite, not yours. Check the table with a live query before extracting it.
