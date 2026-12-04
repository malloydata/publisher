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
- value lookups in the `get_context` MCP tool, one record per lookup;
- raw SQL against a connection, recorded with `decision: "ungated"` because no gate runs on it.

A request to one of those routes writes exactly one record: a success, a refusal before the model is
reached (a bad query parameter or the concurrency cap included), a refusal inside it, a timeout, and
a request the client abandoned (`cancelled`) each produce one. Four paths write none:

- a request body that does not parse, which Express refuses before any route runs;
- `compile` and `sqlSource`, which return a schema or compiled SQL and no rows;
- an `execute_query` or `get_context` call the MCP SDK rejects for failing the tool's argument schema
  before the handler runs (an argument the handler itself refuses is recorded);
- `get_context` calls that look up no value.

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
| `rowCount`, `durationMs`, `executionTimeMs`, `servedFrom` | What came back and how.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `scannedBytes`                                            | Warehouse bytes the query scanned, where the backend reports them inline (BigQuery today). Absent is not zero.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `shape`                                                   | The query's workload shape, with every literal replaced: the source, the view the request named, the dimensions and measures of its first stage, the fields its `where:` reads, its filter expressions with each value as `?`, its time zone, and a `key` two runs of the same question share. See [the workload log](#the-workload-log).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `path`                                                    | What answered the query, from its [path report](materialization.md#which-table-answered-a-query-the-path-report): `servedBy` (`kind`, the `origin` and `tier` of the table that answered, the `tableId` that answered, and `via: "served_copy"` when the served copy answered) and `considered` (each table's `tableId`, `kind`, `outcome`, skip `reason`, the serve verdict's `code` on a `NOT_SERVED` skip, the declining leg's own `declineCode` on a skip a leg declined, such as `served_copy_filter_comparison`, and, for a string comparison it declined, its `comparison`: the `field` path of the queried source, `compare` (`unread`, `none`, `equality`) and `why` (`strings_unread`, `collation_mismatch`, `caller_collate`)). Absent when the query answered live with nothing considered, or when no report could be assembled; `pathUnavailable` tells the two apart. A `code` or `declineCode` is kept only when it is a plain lower-case code, and a `comparison` only when its `compare` and `why` are listed values and its `field` is a plain path; the report's free-text `detail` is never kept. |
| `pathUnavailable`                                         | `true` when the query answered but its path report could not be assembled, so an absent `path` means unknown rather than live with nothing considered. Absent otherwise.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `storageRead`                                             | What the query cost the [storage destination](materialization.md) that answered it: the HTTP requests it made and the bytes they fetched, the Parquet row groups and files it read, and how long it waited for a session. A field that cannot be measured is `null` and named in `notMeasured`, never 0. See [storageRead](#storageread). Absent when the query read no storage destination, or when `duckdb.storageReadStats` is off.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `storageReadUnavailable`                                  | Why a query a storage destination answered has no `storageRead`: `log_read_failed` (the statement that reads the log failed), `not_logged` (the destination's read log is off), `no_session_hold` (no session of the destination was recorded for the statement), or `log_emptied` (the log was emptied under the row cap while the query held a session, so some of its rows may be gone). Absent otherwise.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `connection`                                              | The connection a raw SQL request ran against. Raw SQL records no `modelPath`, `source`, `gates` or `fieldsRead`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `caller`                                                  | The value of the request header the deployment names (below), verbatim. Absent when the request carried none. The MCP routes carry it too.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `traceId`                                                 | The W3C trace id from the request's `traceparent`, when it carried one, so the record joins the request log and the span.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `error`                                                   | The message on a non-ok outcome, with credentials a driver quotes back in it (connection strings, passwords) redacted and the text cut at 2000 characters. A gate's own detail is already redacted there. A connection error carries the text the HTTP answer carries instead: a driver's own message quotes the statement back, and a plain given's value is a literal in it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |

A refused query has no `source`, `gates` or `fieldsRead`, because nothing was compiled for the
caller; it has what the request named and the outcome. The exception is a query refused for reading
past its source's [`#(carries)`](classification.md#the-ceiling-is-checked-per-query): it compiled,
so its record is `bad_request` with the `source`, the `fieldsRead` that crossed the ceiling and
`fieldsReadComplete`, and `error` names the field.

A refused query carries no `shape` either.

## storageRead

A query answered by a storage destination (a `storage=` table, read through its DuckDB instance)
gets a `storageRead` block:

```json
"storageRead": {
  "httpRequests": 22,
  "bytesFetched": 64457174,
  "cacheBytesMissed": 64457174,
  "rowGroupsRead": 20,
  "filesRead": 1,
  "queueWaitMs": 0,
  "coldRead": true,
  "notMeasured": []
}
```

| Field              | What it is                                                                                                                                                                                             |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `httpRequests`     | HTTP requests the query made to the destination's storage, every method and retry included. A warm read still makes one: a `HEAD` that checks the file has not changed.                                |
| `bytesFetched`     | Body bytes of the query's successful `GET` responses (200 and 206), from their `Content-Length`. `null` when a response gave no length.                                                                |
| `cacheBytesMissed` | The bytes the file cache did not hold, which is every byte fetched: equal to `bytesFetched` while the cache is on (DuckDB's default), `null` while it is off.                                          |
| `rowGroupsRead`    | Parquet row groups the query read. Compare it with the stored table's `rowGroups` on its build event to see how much a filter pruned.                                                                  |
| `filesRead`        | Distinct Parquet files those row groups are in.                                                                                                                                                        |
| `queueWaitMs`      | Time the query waited for a DuckDB session of the destination ([`duckdb.sessionsPerDestination`](configuration.md)). Publisher's own query slots never queue: they refuse with 503.                    |
| `coldRead`         | `true` when the query fetched any bytes over the network, `false` when the file cache (or a filter that pruned everything) served it all. `null` when `bytesFetched` is.                               |
| `notMeasured`      | The fields that are `null` because they could not be measured this time: `bytesFetched` and `coldRead` when a response gave no length, `cacheBytesMissed` when the file cache is off. Empty otherwise. |

**How it is measured.** A destination's sessions share one DuckDB instance, so counters read on
the instance before and after a query would also count every other query running on it. Instead,
when the destination's instance opens, Publisher turns on DuckDB's own log for HTTP requests
and for operator events, which include Parquet row-group reads. DuckDB tags each HTTP request and row-group read with
the session that made it. The statement gate runs one statement at a time per session and records
when the query held its session, so the rows of that session inside that span are the query's
alone. As each of the query's statements ends, its result goes back at once, and the query keeps its
session while one statement on it reads those rows back; the session is then handed to the next
statement queued on it. When no other read in flight is on that instance, or could yet be (one not
yet granted a session), the log is emptied there too. On a destination whose reads always overlap
that never happens, so once the log holds 20,000 rows (about 20 MB) the read empties it anyway. Any
query that held a session of that instance while it was emptied records
`storageReadUnavailable: "log_emptied"` rather than a short count. The response does not wait for
either step; the access record does, and is written a few milliseconds after the response. A
stored query that begins while any destination's log is being emptied waits for that to finish
before it runs (2 to 8 ms), since which instance it will read from is not known yet.

**What it leaves out.** Three numbers are not in the block. Two of them, DuckDB 1.5 never gives.
Peak memory is measured per query only by DuckDB's profiler, and a session's profiler cannot be
turned on once the instance's configuration is locked, which happens before any read session
joins; DuckDB refuses it as a global setting and as an option at open. Reads the file cache serves
are not logged or counted; only misses reach the network, and those are `cacheBytesMissed`. Each
will be added when DuckDB can report it. The third is spill: DuckDB records temp-file writes only in
its `FileSystem` log, which also logs every file read. Those writes belong to the whole instance,
not to one query, and keeping that log on made a cold scan about 40 ms slower over six runs.

**Its cost.** Measured over a 45M-row stored table of 366 row groups, reading a query's rows back
took 5 to 12 ms and emptying the log 2 to 8 ms. Both run after the response, while the query still
holds its session, so the caller does not wait for them; the next statement on that session does.
What the caller can wait for is DuckDB writing a log row for each request and row group while the
query runs. Warm, with the setting on and off, query times were the same within run-to-run noise.
Cold, a query making 733 HTTP requests had a median of 357 ms on and 334 ms off, over 26 runs each,
inside a run-to-run spread of more than 100 ms; a query making 367 requests showed no difference.
It runs on every query rather than a sample, so that the slow query is always the measured one.
`duckdb.storageReadStats` turns it off ([configuration.md](configuration.md)): off, nothing is
logged or read and no record carries `storageRead`.

**What the log holds.** Until it is emptied, the destination's log holds each recorded request's URL
and headers. For a signed request, the headers include its credentials: an S3 request's
`Authorization` signature and any session token. The log lives in the instance's memory and is
never written to disk or emitted; Publisher reads counts out of it and nothing else. Only SQL run on
the destination's instance can read it, and the instance's lockdown refuses the logging functions to
every statement but Publisher's own, whatever SQL a model put into a query. The same memory already
holds the credentials themselves, in the destination's secret. Reads that keep overlapping delay the
emptying, so the log can hold them until it reaches 20,000 rows. A read that fails to read the log
empties it anyway, so a failure that repeats cannot let it grow.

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

The records go to the log and nowhere else: a workload analysis reads them from wherever the log is
shipped. Publisher keeps no local copy of them.

Materialization v2's path report (which stored variants the router considered for a query, and why
each was skipped) will attach to the record as `path` when it lands; the store keeps whatever the
record carries, so it needs no change for it.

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
