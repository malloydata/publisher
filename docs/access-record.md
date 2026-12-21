<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The access record

> What this is: the one structured line Publisher writes per query, carrying what an audit
> control asks for, so "who read patient charts last Tuesday, and what did they get" has an
> answer. It records; it decides nothing. The gates decide ([authorize.md](authorize.md)), the
> load refuses ([classification.md](classification.md)), and the pipeline validates.

> **Operating model.** Publisher is a microservice. It runs locally with your own permissions, or
> inside your cloud behind the gateway or application that authenticates your users; it does not
> authenticate anyone itself. The controls on this page are evaluated against what each request
> carries, so they enforce your policy only when that gateway authenticates the user, sets the
> givens from the verified identity, and is the only way to reach Publisher. See
> [the operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway).

Every route that runs a query emits one record per request, on success and on refusal alike:

- the REST query route, `POST …/models/{path}/query`;
- the `execute_query` MCP tool;
- the `report_api` MCP tool a report panel calls, which runs its tiles through the query route;
- value lookups in the `get_context` MCP tool, one record per lookup;
- raw SQL against a connection (`…/sqlQuery` and `…/sqlTemporaryTable`), recorded with
  `decision: "ungated"` because no gate runs on it;
- a table's stats (`…/tables/{table}/stats`) on a connection whose stats count the table's rows
  (DuckDB, MotherDuck), recorded `ungated` as raw SQL is. A DuckLake connection reads only its
  catalog's metadata, and writes no record.

A request to one of those routes writes exactly one record: a success, a refusal before the model is
reached (a bad query parameter included), a refusal at the concurrency cap (a model query takes its
slot once the model resolves, so its record carries the `version` that would have answered), a
refusal inside the model, a timeout, and a request the client abandoned (`cancelled`) each produce one. These paths write none:

- a request body that does not parse, which Express refuses before any route runs;
- `compile` and `sqlSource`, which return a schema or compiled SQL and no rows (`sqlSource` still
  runs the caller's SQL against the connection to read its schema, so it is one of the raw-SQL
  routes a gateway must restrict; see [the operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway));
- an `execute_query` or `get_context` call the MCP SDK rejects for failing the tool's argument schema
  before the handler runs (an argument the handler itself refuses is recorded, and so is an
  `execute_query` a [package URL](ai-agents.md#one-package-the-package-url) refuses for naming
  another package, as `bad_request` with the package it asked for);
- `get_context` calls that look up no value, which includes one a package URL refuses before it
  looks anything up;
- a `report_api` `query` missing an argument it needs (`environmentName`, `packageName`, `path`),
  refused 400 before it reaches the query route;
- a table stats request refused before its read: the concurrency cap, a table outside a managed
  connection's readable schemas, or an unknown connection.

Materialization builds run as the system, not as a caller, and are not recorded. The record is separate from the request
log, which is a debug-grade dump of the request and response bodies, and from the gate metrics,
which count decisions with no identity attached.

## What it carries

| Field                                                     | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| --------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `event`                                                   | Always `access`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `environment`, `package`, `version`, `modelPath`          | Where the query went. `version` only on a versioned package.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `queryName`, `requestedSource`, `adHoc`                   | What the request named: a named query, a source, or query text.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `source`                                                  | The source the compiled query entered, which is the source whose gates decided.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `gates`                                                   | The `#(authorize)` and `#(access_filter)` expressions in force on that source, as the model declares them.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `decision`                                                | `open` (no gate), `admitted` (a lock admitted, no row filter), `filtered` (a row filter was grafted), `bypassed` (the data-management header skipped the gates), `ungated` (a route with no gate to run, raw SQL).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `givenNames`                                              | The names of every given supplied, secure or not.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `secureGivens`                                            | The values of the supplied givens declared `#(secure)`: the caller's attributes as the trusted tier resolved them (roles, organizations), which is what an audit line is for. A plain given's value is never recorded: the caller chose it, and it already sits in the warehouse's own query log.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `gateGivenNames`                                          | The names the grafted row filters read.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `fieldsRead`                                              | Every dimension and measure the compiled query references, by path from the source (`patient.ssn` through a join), each with its classes as the model declares or infers them. A field that declares a class below what its inputs carry also lists those classes as `dropped`, and its inputs are listed as reads of their own.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `fieldsReadComplete`                                      | `false` when a read could not be placed or the join walk stopped at its bound, so `fieldsRead` may be short. A record with `true` lists every field the query read.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `outcome`, `status`                                       | `ok` 200; `denied_lock` 403 (an `#(authorize)` lock does not admit the caller, or could not be decided for this caller); `denied_filter` 403 (a row-level gate could not apply to the query, or could not be resolved at all and failed closed, as `publisher_authorize_row_level_total{decision="denied_by_gate"}` books it); `refused_surface` 404 (the package's curation keeps the source off its surface); `not_found` 404 (a missing environment, package, model or source); `bad_request` 400; `cancelled` 499 (the client abandoned the request); `error` otherwise.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `rowCount`, `durationMs`, `executionTimeMs`, `servedFrom` | What came back and how.
| `mode`                                                    | `simulated` when the table `servedFrom` names was predicted by [simulated materialization](materialization.md#simulated-materialization) and never built, so the rows, latency and cost came from live. Such an answer is never a stored hit: a workload reader must not count it as one. Absent otherwise.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `scannedBytes`                                            | Warehouse bytes the query scanned, where the backend reports them inline (BigQuery today). Absent is not zero.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `shape`                                                   | The query's workload shape, with every literal replaced: the source, the view the request named, the dimensions and measures of its first stage, the fields its `where:` reads, its filter expressions with each value as `?`, its time zone, and a `key` two runs of the same question share. See [the workload log](#the-workload-log).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `path`                                                    | What answered the query, from its [path report](materialization.md#which-table-answered-a-query-the-path-report): `servedBy` (`kind`, the `origin` and `tier` of the table that answered, the `tableId` that answered, `via: "served_copy"` when the served copy answered, `mode` (`simulated`, `local`, `draft` or `published`: how that table came to be; `simulated` is a table never built, whose rows came from live), `measuredOn` (`table` or `live`: what the answer was measured on), and `stale: true` when a table that answered is past its freshness window and within its bound, so it served marked stale) and `considered` (each table's `tableId`, `kind`, `outcome`, skip `reason`, the serve verdict's `code` on a `NOT_SERVED` skip, the declining leg's own `declineCode` on a skip a leg declined, such as `served_copy_filter_comparison`, and, for a string comparison it declined, its `comparison`: the `field` path of the queried source, `compare` (`unread`, `none`, `equality`) and `why` (`strings_unread`, `collation_mismatch`, `caller_collate`)). Absent when the query answered live with nothing considered, or when no report could be assembled; `pathUnavailable` tells the two apart. A `code` or `declineCode` is kept only when it is a plain lower-case code, and a `comparison` only when its `compare` and `why` are listed values and its `field` is a plain path; the report's free-text `detail` is never kept. |
| `pathUnavailable`                                         | `true` when the query answered but its path report could not be assembled, so an absent `path` means unknown rather than live with nothing considered. Absent otherwise.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `storageRead`                                             | What the query read from the storage of the [extract](materialization.md) that answered it: the HTTP requests it made and the bytes they fetched, and the Parquet row groups and files it read. See [storageRead](#storageread). Absent when no extract answered the query, or when `duckdb.storageReadStats` is off.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `storageReadUnavailable`                                  | Why a query an extract answered has no `storageRead`: `not_logged`, `no_session_hold`, `log_read_failed`, `log_emptied`, `clock_stepped` or `timed_out`. See [storageRead](#storageread). Absent otherwise.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `connection`                                              | The connection a raw SQL request ran against. Raw SQL records no `modelPath`, `source`, `gates` or `fieldsRead`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `caller`                                                  | The value of the request header the deployment names (below), verbatim. Absent when the request carried none. The MCP routes carry it too.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `traceId`                                                 | The W3C trace id from the request's `traceparent`, when it carried one, so the record joins the request log and the span.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `testRunId`                                               | The id of the test run that issued the query: a `#(test)` note run by `POST …/test-runs`, MCP `run_tests` or `--check-tests` ([testing.md](testing.md#on-a-server)). Absent on every other query. Not yet a column of the logs store. |
| `error`                                                   | The message on a non-ok outcome, with credentials a driver quotes back in it (connection strings, passwords) redacted and the text cut at 2000 characters. A gate's own detail is already redacted there. A connection error carries the text the HTTP answer carries instead: a driver's own message quotes the statement back, and a plain given's value is a literal in it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `error`                                                   | The message on a non-ok outcome, with credentials a driver quotes back in it (connection strings, passwords) redacted and the text cut at 2000 characters. A gate's own detail is already redacted there. A connection error carries the text the HTTP answer carries instead: a driver's own message quotes the statement back, and a plain given's value is a literal in it. A statement the database refused over the rows it read (a `400` whose message can quote the value a cast refused) carries `The database refused a value the statement read.`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `errorCode`                                               | The error's code on a non-ok outcome: Publisher's error kind, a driver's own code (a SQLSTATE), or the error's class name. Never its message. The logs store keeps this, and not `error`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |

A refused query has no `source`, `gates` or `fieldsRead`, because nothing was compiled for the
caller; it has what the request named and the outcome. The exception is a query refused for reading
past its source's [`#(carries)`](classification.md#the-ceiling-is-checked-per-query): it compiled,
so its record is `bad_request` with the `source`, the `fieldsRead` that crossed the ceiling and
`fieldsReadComplete`, and `error` names the field.

A refused query carries no `shape` either.

## storageRead

A query answered by an [extract](materialization.md) gets a `storageRead` block. It says what the
query read from the extract's storage:

```json
"storageRead": {
  "httpRequests": 22,
  "bytesFetched": 64457174,
  "rowGroupsRead": 20,
  "filesRead": 1
}
```

| Field           | What it is                                                                                                                                                                                                                                                                                                             |
| --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `httpRequests`  | HTTP requests the query made to the storage, every method and retry included. A warm read still makes one: a `HEAD` that checks the file has not changed.                                                                                                                                                              |
| `bytesFetched`  | Body bytes of the query's successful `GET` responses (200 and 206), from their `Content-Length`. `0` when nothing was fetched: the file cache, or a filter, served it all. `null`, never 0, when a response gave no length.                                                                                            |
| `rowGroupsRead` | Parquet row groups the query read.                                                                                                                                                                                                                                                                                     |
| `filesRead`     | Distinct Parquet files those row groups are in. Compare it with `storedTable.files` on the extract's build event to see how many files a filter skipped. That compares files only: row groups skipped inside a file are not visible from the build event, so a one-file table shows 1 of 1 however selective the scan. |

Time spent waiting for a DuckDB session is not here. The query's usage record already has it, as
`gate_wait_ms`.

A query an extract answered that has no block says why, in `storageReadUnavailable`:

- `not_logged`: the destination's read log is off. Turning it on failed, or the instance was locked
  before it could be.
- `no_session_hold`: no session of the destination was recorded for the query.
- `log_read_failed`: the statement that reads the log failed.
- `log_emptied`: the log was emptied while the query held a session, so some of its rows may be gone.
- `clock_stepped`: the wall clock jumped by 10 ms or more while the query held a session (an NTP
  step, a VM resume), so the time span its rows are read by is wrong.
- `timed_out`: the read had not finished 2 seconds after the response, so the record was written
  without it.

**How it is measured.** An extract's statements run on sessions of its storage destination, and
those sessions share one DuckDB instance. Counters read on the instance before and after a query
would count every other query running on it too. So when the instance opens, Publisher turns on
DuckDB's log for HTTP requests and for operator events, which include Parquet row-group reads.
DuckDB tags each row with the session that wrote it. The statement gate runs one statement at a time
per session, and records when the query held its session. The rows of that session inside that time
span belong to the query alone.

Each statement goes like this:

1. The statement runs, and its result goes back to the caller.
2. The query keeps its session, and one statement on that session reads the rows back.
3. If no other read in flight holds a session of that instance, the log is emptied too. A
   destination whose reads always overlap never gets there, so once its log holds 20,000 rows (about
   20 MB) it is emptied anyway. A query that held a session while that happened says `log_emptied`
   rather than give a short count. The count is checked only after a statement finishes, so the cap
   limits what piles up across statements, not what one statement writes. The log can reach 20 MB
   plus whatever the statements running at that moment write: a scan that considers 50,000 row
   groups writes 50,000 rows before anything checks.
4. The session is handed to the next statement queued on it.

Steps 2 and 3 also run after a statement that failed, so a destination whose reads keep failing
still empties its log. The response does not wait for steps 2 and 3. The access record's log line
does, for at most 2 seconds. Its trace attributes are set at the response, since the span ends then.

**What it leaves out.** DuckDB 1.5 does not report three numbers, so they are not in the block:

- Peak memory. Only DuckDB's profiler measures it per query, and the profiler cannot be turned on
  once the instance is locked.
- File-cache hits. They are neither logged nor counted. Only misses reach the network, and those
  are `bytesFetched`.
- Spill. DuckDB records temp-file writes only in its `FileSystem` log, which belongs to the whole
  instance. Keeping that log on made a cold scan about 40 ms slower over six runs.

**Its cost.** Measured on 2026-12-06 with one Parquet file of 366 row groups (36.6M rows), served
by a local HTTP server, with the file cache off. Each query ran 30 times with logging on and 30 times
with it off, interleaved:

| Query                        | Requests | Off (median) | On (median) | Reading back and emptying, after the response |
| ---------------------------- | -------- | ------------ | ----------- | --------------------------------------------- |
| Full scan                    | 367      | 731 ms       | 734 ms      | 4.1 ms                                        |
| Selective (1 row group read) | 3        | 3.6 ms       | 6.5 ms      | 2.6 ms                                        |

The full scan's difference is inside run-to-run noise. The selective query pays about 2.5 ms, and
the same 2.5 ms appears with the log on but nothing read back. That cost is DuckDB writing its log:
it logs every row group a scan considers, including the ones it skips, so a query that reads 1 row
group of 366 still writes 365 rows. The cost grows with the number of row groups in the table, at
about 7 µs each, not with how much the query reads. Real object storage takes 20 to 50 ms per
request, so there it is a small share of a query. Reading back and emptying runs after the
response, while the query still holds its session: the caller does not wait for it, and the next
statement on that session does.

It runs on every query rather than a sample, so that the slow query is always the measured one.
`duckdb.storageReadStats` turns it off ([configuration.md](configuration.md)): off, nothing is
logged or read, and no record carries `storageRead`.

**What the log holds.** Until it is emptied, the destination's log holds each recorded request's URL
and headers. For a signed request, the headers include its credentials: an S3 request's
`Authorization` signature and any session token. The log lives in the instance's memory and is
never written to disk or emitted; Publisher reads counts out of it and nothing else. Only SQL run on
the destination's instance can read it, and the instance's lockdown refuses the logging functions to
every statement but Publisher's own, whatever SQL a model put into a query. The same memory already
holds the credentials themselves, in the destination's secret. Reads that keep overlapping delay the
emptying, so the log can hold them until it reaches 20,000 rows.

## What it can leave out

`secureGivens` is read from the givens the entry model declares. On a gate shaped as a hub, where the
gate is written in another model and reads a `#(secure)` given the entry model does not itself
declare, the record can omit that given's value. The query is still gated on the real value; only the
record is short. An audit that needs that value reads it from the gateway that set it.

## Where it goes

The record is written through the server's logger at `info`, as JSON when the logger is in JSON
mode, under the message `Access record`, so it lands wherever the operator already ships logs.
The same facts are set as attributes on the active span (`publisher.access.*`), so a trace shows
the decision beside the query. Retention, integrity and tamper evidence are the log store's;
Publisher writes and forgets.

## The workload log

`shape` makes the access records a workload log too: what was asked of each source, keyed so the
runs of one question count together, beside how it was served (`servedFrom`, and `path` for which
materialized table answered and why the others did not) and what it cost (`durationMs`,
`scannedBytes`). It is read from the compiled query's first stage, which is the one
that reads the source, and it records names and the structure of expressions, never a value: a
filter `region = 'west'` is recorded as `region` among `filteredDimensions` and `=(region,?)`
among `filters`. A field the query defines is recorded by its expression without its alias, so
`n is count()` and `rows is count()` agree. A row filter a gate grafts is not in the shape; it is in
`gates` and `decision`. A list of values is one `?` however long, so a multi-select tile is one shape
whatever is selected, and a function call is recorded by its name and arguments (and a window
function by the fields it partitions by). `view` names the view the request named, but is not in
the `key`: `run: orders -> by_region`, the same view requested by name, and the same fields written
out are one shape. `complete` is `false` when a field could not be placed as a dimension or a
measure, and `nested` is `true` when the stage nests a query, inline or a named view; the nest is
not in the shape, and a nested view is not counted as a dimension.

Each record goes to the log, and, with `PUBLISHER_LOGS_ENABLED=true` (off by default), to the logs
store as one `server.query` row, readable through the built-in `logs` environment
([local-state.md](local-state.md#the-logs-store)). The stored copy drops the `#(secure)` given values
and the error's message, keeping its `errorCode`; the log line keeps both, for audit. The same row
is an OpenTelemetry log record (`publisher.query`), so a collector set with
`OTEL_EXPORTER_OTLP_ENDPOINT` receives it whether the store is on or off.

## Who the caller is

Publisher does not authenticate: it is meant to sit behind a gateway that does
([security-posture.md](security-posture.md)). The gateway names the caller by setting a request
header, and Publisher copies that header's value into the record as `caller`. The header is
`x-publisher-caller` by default and `PUBLISHER_CALLER_HEADER` renames it
([configuration.md](configuration.md)). On the MCP routes the caller and the `traceparent` trace id
come from the MCP request's own headers, the same way. The value is opaque to Publisher: a user id, an email, a
service account, whatever the gateway's identity is. A deployment that exposes the query port
without a gateway gets whatever the client wrote there, which is to say nothing it can trust, the
same caveat as a plain given.

## What it is for

A review that checks a package against a policy can mark an audit control (HIPAA 164.312(b), SOC
2 CC7.2, PCI DSS 10.2, NIST 800-53 AU-2) provable rather than "not provable here" when the
deployment ships these records somewhere durable. A breach investigation reads `fieldsRead` and
`caller` instead of reconstructing from SQL. And because `fieldsRead` carries classes, the record
reads in the policy's words: a line that says three `phi.direct_identifier` fields were read by a
caller admitted as `billing` is the line an auditor was going to ask for.

The record never changes what a query returns, and a failure to build or emit it never fails the
query: the query's own answer or error is what the caller gets, and the failure is logged.
