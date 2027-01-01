<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Extracts: a copy in a managed database, never answered live

An extract copies a query's rows into a managed DuckLake database and answers every read of its target from that copy. It is not a cache: when the copy cannot answer (not built yet, expired, refused) the reader gets 409 `SOURCE_REFUSED`, never a live answer.

```malloy
#(extract) into="lake.station_days" freshness.window="1h" freshness.max="1d"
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

A table in the warehouse (`#(materialize)`, `#(rollup)`) and an extract both make a slow query fast, and which one to use is the user's decision. The difference to put before them: a table in the warehouse keeps a live answer as the fallback, and an extract has none. Reasons to choose an extract:

- the source's warehouse cannot or must not be written (a read-only role);
- sources on two connections must join: both extracts live in one database, so the join compiles there, where their origins would be refused across connections;
- the data should be answered from the managed database rather than the warehouse (cost, isolation, a slow origin).

What it costs: the copy holds what the connection's account could see when it built, and gates on the target apply per reader over it; readers get 409 until the first build and past its freshness bound; the copy is fixed at copy time (its types, its text comparisons); nothing may be stored over an extract (a `#(materialize)` or `#(rollup)` over a source that reads it is refused alone, `extract_reader_stored`, and answers from the copy); and no other package's model can read the copy (`extract-read-out-of-scope`): another package reads its data through the owning package's sources, or declares an extract of its own.

## Rules the load enforces (each fails the whole package unless it says alone)

- **A query-shaped target only**: a named `query:`, a `view:`, or a source written as `source: s is ... -> { ... }`. A table-rooted `source: s is conn.table('t') extend {}` fails (`extract-not-query`).
- **Name the columns.** List what you copy; `select: *` copies every column, and one the copy cannot hold refuses that extract (next section). Read the table's columns and native types first (`search_database_schema` with the table's name) so you can leave out or cast the ones below. Name the table in full, or the load fails (`extract-table-unqualified`): its project on BigQuery (`'proj.dataset.table'`), its schema on Postgres, its database and schema on Snowflake and SQL Server, its database on MySQL, its catalog and schema on Trino and Databricks.
- **`into="<managed connection>.<table>"`**, exactly two parts, letters, digits and underscores. A warehouse connection or three parts fails as `extract-into-invalid`; a database the environment does not have, or one still being created, fails as `extract-destination-unconfigured`, naming it. One target per extract; targets compare case-insensitively.
- **Keys**: `into=`, `freshness.window=`, `freshness.max=`, `refresh=`, `watermark=`, `merge_key=` (one column), `lookback=`, `query_metadata.<name>=`. `freshness.fallback=` fails the load: an extract never answers live, so it always refuses.
- **Gates and givens sit outside the copied part.** On the target source or its extension they apply per caller over the copy, as strictly as live. Inside `-> { ... }`, or on any source it reads, they fail the load (`extract-caller-dependent`).
- **Not with `#(materialize)` or a `#(rollup)` on the same definition** (`extract-and-stored`), and not in a notebook.
- **Refine a view target only where the copy can answer.** A `view:` that refines or nests the target view, or a model-level refinement that does not compile against the copy, fails the load (`extract-refined`); a refinement at query time is answered or refused 400 (below). A `watermark=` or `merge_key=` must name a column of the copied output (`extract-key-not-output`).
- **Read a target through the model, not raw SQL.** A `.sql()` on the database that names a declared target is refused at compile, and an extract whose own query reads that database through `.sql()` fails the load (`extract-origin-unsupported`). A `.sql()` on the origin is fine.
- **Origins**: Postgres, BigQuery, Snowflake, DuckDB (package files), SQL Server, MySQL, Databricks, Trino, a `publisher` proxy, and another extract's target (a chained extract). MotherDuck and a managed database's own tables fail the load (`extract-origin-unsupported`). An extract that reads both another extract and a stored table is refused alone (`extract-upstream-refused`): read one or the other.
- **The origin must answer for the query.** When the extract's query cannot compile against its origin (a table or a column it reads does not exist), that extract alone is refused and its readers get 409 with the cause; but any definition that names one of its columns (a `dimension:` or `measure:` over it, a `select: id`) fails to compile, and with it the load or publish (424). Check the table with a live query before extracting it.

## What the copy can hold

Checked against the origin when the package is published or reloaded, and again after a published version loads. A type or collation finding here refuses that extract alone: its readers get 409 `SOURCE_REFUSED` with the extract's own `extract-*` finding code, the rest of the package serves. After a fix at the origin, reload the package, a published version too. After a fix to the query, reload it, or for a published version bump `version` in `publisher.json` and publish. An origin that could not be reached or described, while the extract's query still compiles, needs neither: the extract builds once the origin answers. A query that cannot compile against its origin (above) stays refused until a load compiles it: create the table or column, then reload. An extract that already has a copy keeps answering from it instead, with the finding on the package's status and a warning, until a standalone run over every source drops it: on a standalone server, fix it first or run the other sources by name.

- **Types.** BigQuery INT64, FLOAT64, NUMERIC, BOOL, DATE, TIMESTAMP, DATETIME (as a timestamp), STRING, ARRAYs and STRUCTs copy. Every other BigQuery type (GEOGRAPHY, BIGNUMERIC, TIME, BYTES, JSON, INTERVAL, ...) is `extract-type-unmapped`, and the finding's `fix` names the cast (BIGNUMERIC to NUMERIC, the rest to STRING): leave the column out, or cast it in the query. A `nest:` in the copied output is refused. Snowflake OBJECT and ARRAY are refused; `NUMBER(p,0)` copies as BIGINT and a value past 64 bits fails the build. Timestamps keep microseconds; a build that meets a digit past the microsecond, or an integer past 64 bits, fails (`extract-precision-lost`): a build failure, so the copy is never built, or the previous one keeps answering. A Postgres numeric with no fixed scale (a bare `numeric`, an `avg`, column arithmetic) is refused (`extract-numeric-unconstrained`) until cast to `numeric(p,s)`; `sum`, `min` and `max` of a `numeric(p,s)` copy as they are. The message sometimes names a type as "sql native": read it as the origin's type.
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
- Past the window the copy still answers, marked stale, until its bound: `freshness.max="1d"`, or twice the window when none is written. Past the bound every read fails 409 `SOURCE_REFUSED` (`load-table-expired`) until a newer copy lands. With no window on the tag or in the package's default, and no `freshness.max`, the copy never expires. `freshness.max` must not be shorter than the window, and it is read only from the extract's own line, never inherited.
- Units are a whole number and `s`, `m`, `h`, `d` or `w`.

## Reading it, and proving it answered

- Readers name the target as usual; inside the declaring package, `<connection>.table('<table>')` on the `into=` name reads the copy too.
- An answer from the copy has `servedFrom: "extract"` and `path.servedBy.kind: "extract"`. Its age: MCP `execute_query`'s compact `path.servedBy.dataAsOf` (the oldest copy that answered); the full REST result lists each copy in `path.servedBy.extracts[]` with its `generation` and `dataAsOf`. Check it on the published version, then compare a few rows with a live reader of the same query written without the annotation.
- **409 `SOURCE_REFUSED`**, branched on its `finding.code`: `load-table-unbuilt` (no copy yet: wait for the build, retry once), `load-table-expired` (past the bound), or the extract's own `extract-*` code (refused at load; the message says what to fix). A join of two extracts answers 409 when either side cannot, never half live. A 503 `EXTRACT_CATALOG_UNREADABLE` with `Retry-After` means the database could not be read for a moment: retry. Branch on the codes, not the message.
- **Refining a target at query time.** `run: s -> v + { where: … }` is answered from the copy, but only on an output that is a plain column of the source; a `where:` on a measure or a view-only output, a nest of the view, or the view on an extension of the source answers 400 `EXTRACT_REFINEMENT_REFUSED`, naming what it needs. A view that uses `limit:`, `all()`, `calculate:` or a nest warns `extract-refinement-filters-output`: a refinement filters its stored output, so it can differ from live. For a dashboard filter, make the filtered field a plain output column of the view.
- A query with a `timezone:` other than the build's (UTC unless the extract query sets one) that reads a stored truncation (`start_date.day` copied as a column) is refused 400 `EXTRACT_TIMEZONE_REFUSED`. Grouping by day in the copied query makes a much smaller copy and suits most dashboards; when readers set their own time zones, copy the timestamp and compute the truncation in the `extend`, as the example does.
