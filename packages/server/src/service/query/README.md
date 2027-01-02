# query

## Purpose

The query path once a model resolves: one query against one model, served
from a stored table or run live. It pins the stored-table snapshot, routes
the query over the serving legs, hands the chosen form to governance, runs
it within the row, byte, time and concurrency limits, and writes the report
of how it was served.

It does not decide whether a caller may read a source
(`service/governance/`, `QueryGovernor.govern()`), build or bind stored
tables, judge whether one still matches
([`docs/design/bindings.md`](../../../../../docs/design/bindings.md)), or
define the serving legs (`service/materialization/serve/`). It does
not resolve the model either: `Model.runQuery` in `service/package/model.ts`
owns the model and hands its request here.

## Interface

**Public files:** `model_serving.ts`, `query_concurrency.ts` and
`query_request_timeout.ts`.

Each, as [`module_public.mjs`](../../../module_public.mjs) declares it:

- [`model_serving.ts`](./model_serving.ts): `ModelServing`, the query
  pipeline, constructed by `service/package/model.ts` with a
  `ModelServingHost` (what the model supplies: its governor, compile error,
  surface check, input verdicts, extract targets). Answers
  `ModelQueryResults`.
- [`query_concurrency.ts`](./query_concurrency.ts): `QuerySlots`, the
  per-process cap on in-flight queries (`tryAcquire`, the Express
  `middleware` and `guard`); `LoadSlots`, a separate pool for heavy admin
  writes. Built by `boot/main_server.ts` and used by the routes, the MCP
  tools, `usecases/query.ts`, `retrieval/` and `service/admin/`.
- [`query_request_timeout.ts`](./query_request_timeout.ts):
  `requestTimeoutMs`, a request's own `timeoutMs` checked against the
  configured maximum. Used by `routes/` and the MCP `execute_query` tool.

Other files reached from outside, each an allowlisted pair in
`module_public.mjs`: `json_utils.ts` (`bigIntReplacer`),
`query_cap_metrics.ts`, `model_limits.ts`, `query_timeout.ts`
(`runWithQueryTimeout`) from `controller/`, `mcp/` and `usecases/`;
`model_query_request.ts`, `model_query_compile.ts`, `query_serving.ts` and
`query_target.ts` from `service/package/model.ts` (and
`model_query_request.ts` from `usecases/run_model_query.ts`, `query_target.ts`
from `usecases/query.ts`); `query_router.ts` from
`materialization/serve/`; `query_execution.ts` from
`service/compile/compile_source.ts`.

## Domain model

- `QueryRequest` and `QueryPrivileges`
  ([`model_query_request.ts`](./model_query_request.ts)): what any caller may
  send, kept apart from the flags that relax a governance check, so a request
  field cannot widen what a query may read.
- `QueryTarget` ([`query_target.ts`](./query_target.ts)): `adhoc` text, a
  `view` on a source, or a `named_query`; every transport reads the kind from
  `queryTargetOf`.
- `Variant`, `ConsideredVariant` and `RouteDecision`
  ([`query_router.ts`](./query_router.ts)): the candidate compiled forms of a
  query over stored data, why each was skipped, and which answered. The
  `Answer` they turn into is defined in `materialization/serve/leg.ts`.
- `ModelQueryResults`: the result, its serialized and compact forms, the row
  limit and where it came from, and the backend query id.

A query moves through six stages, each a method of `ModelServing`:

1. **pin**: the model's snapshot pinned once, so every leg, the run and the
   path report read the tables bound at one instant;
2. **prepare**: the query boundary, the pre-compile checks, the caller-text
   guards, filter injection and the caller's live compile;
3. **route**: the legs for the pin, tried in order by the router, into one
   `Answer`;
4. **govern**: `govern()` on whatever answered;
5. **run**: the governed runnable, retried live when a stored read fails and
   every binding it read allows it;
6. **report**: the caps, the metrics, the access record and the path report.

## Architecture

- **Pipeline**: [`model_serving.ts`](./model_serving.ts) drives the stages.
  [`query_serving.ts`](./query_serving.ts) turns each leg into a router
  candidate (`variantsOf`), asks read admission, turns the router's decision
  into an `Answer` (`answerOf`) and assembles the path report
  (`queryPathFor`). [`query_router.ts`](./query_router.ts) takes the first
  candidate that compiles and covers the query, else live; it never rewrites
  the caller's text. A row-level gate can veto a candidate first.
- **Guards**: [`index_query_guard.ts`](./index_query_guard.ts) refuses an
  index query sent live against a source that declares a stored table of its
  own and has none ready.
  [`model_query_compile.ts`](./model_query_compile.ts) locates compile errors
  in the caller's text and refuses more than one `run:`.
- **Refusals**: [`refused_source_name.ts`](./refused_source_name.ts) picks the
  source name that the answer to a refused query gives.
- **Execution**: [`query_execution.ts`](./query_execution.ts) prepares, caps
  rows, runs and serializes within the caps, and maps a run failure to the
  status the caller sees. [`model_limits.ts`](./model_limits.ts) holds the row
  and byte caps; [`query_cap_metrics.ts`](./query_cap_metrics.ts) counts a 413.
- **Result fixes**: [`drill_metadata.ts`](./drill_metadata.ts) corrects the
  drill metadata Malloy writes; [`result_records.ts`](./result_records.ts)
  fills a record's declared keys missing from a row, and refuses text in a
  column of numbers;
  [`live_big_integers.ts`](./live_big_integers.ts) and
  [`live_float4.ts`](./live_float4.ts) render a stored answer's big integers
  and `real` values as live Postgres gives them;
  [`json_utils.ts`](./json_utils.ts) serializes a BigInt.
- **Time and concurrency**: [`query_timeout.ts`](./query_timeout.ts) runs a
  query under the configured timeout in a session scope
  (`sessions/scope.ts`), so a statement on a brokered session is cancelled on
  the database ([`docs/database-sessions.md`](../../../../../docs/database-sessions.md)).
  `QuerySlots` counts held slots in memory and refuses past
  `PUBLISHER_QUERY_MAX_CONCURRENT` with a 503; with the cap set to `0` it
  holds no slot but still counts running queries, which the memory governor
  reads. `LoadSlots` wraps a `BoundedSemaphore` (`service/locks/`) that waits up to 60 s
  in arrival order, then refuses. `QuerySlots` does not queue.

Nothing here is persisted. The access record is written through
`governance/access_record.ts` ([`docs/access-record.md`](../../../../../docs/access-record.md)).

Dependencies in: `service/governance/` (the governor, authorize, givens,
filters, the access record), `materialization/domain/` and
`materialization/serve/` (legs, read admission, the path report, variants),
`service/extracts/`, `service/inputs/` (binding checks and refusals),
`service/connections/` and `service/duckdb/` (statement metadata, timing,
storage reads), `service/sessions/`, `service/locks/`, `service/core/`
(Malloy text, annotations), `model/ir/` and `model/translator_error.ts`.

Dependencies out: `service/package/model.ts`, `boot/`, `routes/`,
`controller/`, `mcp/`, `usecases/`, `retrieval/`, `service/admin/`,
`service/compile/`, `materialization/serve/`,
`service/connections/statement_cancel.ts` (`query_concurrency`).

## Where to start reading

1. [`model_serving.ts`](./model_serving.ts): the header and `ModelServing`'s
   stage methods.
2. [`query_serving.ts`](./query_serving.ts) and
   [`query_router.ts`](./query_router.ts): how a leg answers.
3. [`query_execution.ts`](./query_execution.ts): running and serializing.
4. [`query_concurrency.ts`](./query_concurrency.ts): admission by slots.
