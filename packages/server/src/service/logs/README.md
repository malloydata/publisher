# logs

## Purpose

The server's own event log. Publisher emits typed **events** (one per query,
MCP tool call, built source and build run) as OpenTelemetry log records. When
`logs.enabled` is on, it keeps them in a **logs store**, a DuckDB file under
`publisher_data/logs/`, and serves that store as the built-in **`logs`
environment**. That is an `Environment`
([server-domain.md §1.1](../../../../../docs/design/server-domain.md#11-the-tree-sd-k-d1))
that comes from neither the config nor publisher.db and is set up afresh on
every boot. The user-facing contract is
[`docs/local-state.md`, "The logs store"](../../../../../docs/local-state.md#the-logs-store).
The query event is the [access record](../../../../../docs/access-record.md)
without its secrets.

It does not build the access record (`service/governance/access_record.ts`
does, and emits it through here), and it does not own the bundled logs
package's models (`src/logs-package/`).

## Interface

Declared public files (`MODULE_PUBLIC` in `packages/server/module_public.mjs`):
[`builtin_environment.ts`](./builtin_environment.ts) and
[`log_store_exporter.ts`](./log_store_exporter.ts). `events.ts` and
`query_event.ts` are reached through allowlisted imports.

- [`builtin_environment.ts`](./builtin_environment.ts): `setUpLogsEnvironment`
  (called by `service/server_root/environment_store.ts`);
  `assertEnvironmentWritable`, `refuseBuiltinEnvironment`,
  `isBuiltinEnvironment`, `takesBuiltinName`, `LOGS_ENVIRONMENT` (called by
  the controllers in `controller/`, `usecases/connections.ts`,
  `service/server_root/store_rows_missing.ts` and
  `mcp/tools/get_context_levels.ts`); `stopRetention` (called at shutdown by
  `service/server_root/health.ts`).
- [`log_store_exporter.ts`](./log_store_exporter.ts): `logStoreExporter()`,
  registered by `boot/instrumentation.ts` when the OpenTelemetry SDK starts.
- [`events.ts`](./events.ts): `emitEvent`, `eventsEnabled`. Called by
  `mcp/register_tool.ts`, `service/governance/access_record.ts`,
  `service/materialization/run/run_telemetry.ts` and
  `service/environment/environment.ts`.
- [`query_event.ts`](./query_event.ts): the `publisher.query` attributes from
  a query's access record. Called by `service/governance/access_record.ts`.

## Domain model

**Event.** A name from `EVENT_TABLES` ([`tables.ts`](./tables.ts)):
`publisher.query`, `publisher.tool_call`, `publisher.build` or
`publisher.build_run`. Each name maps to one `server.*` table and an
attribute prefix, and a column's attribute is `<prefix>.<column>`.
`tables.ts` is the one definition: the store's DDL and the exporter's cast
both read it, and `EventAttributes<N>` types an emit site against the
columns. `emitEvent` stamps an `event.id` UUID and never throws to its
caller. It emits only when something takes events: the store
(`logs.enabled`) or an OTLP collector (`OTEL_EXPORTER_OTLP_ENDPOINT`).
`logs.enabled` gates the store and never the collector.

**The query event** ([`query_event.ts`](./query_event.ts)) is the access
record minus the `#(secure)` given values, with the error reduced to its
code, because a driver can quote a value back in its message. `QueryRecord`
is declared here rather than imported, since `access_record.ts` is the
emitter.

**The logs store** is a `LogSink` ([`log_store.ts`](./log_store.ts)), which
has a `serverId`, a `write` (an upsert by `event_id`) and a `prune` that
deletes `server.*` rows only. `LocalSink` ([`local_sink.ts`](./local_sink.ts))
is the one implementation. The store carries a schema version
(`STORE_SCHEMA_VERSION`, `STORE_COMPATIBLE_WITH`) in `logs_meta`. A newer
server adds columns, and an older server refuses a store it cannot read
(`LogStoreSchemaError`), which becomes the environment's load error.

**The exporter's lifecycle** ([`log_store_exporter.ts`](./log_store_exporter.ts)):
_holding_ (up to `MAX_HELD_ROWS`, with overflow counted in
`publisher_logs_dropped_total`), then either _attached_ (`attach(sink)`
writes the held rows first, then one batch at a time, in order) or
_discarded_ (`discard()` when no store opens in this process).

**The built-in environment** ([`builtin_environment.ts`](./builtin_environment.ts)).
Its directory carries a `.publisher-builtin` marker. A directory without the
marker belongs to someone else and is never taken over
(`builtinDirectoryOwner`), so a configured environment named `logs` in any
case wins (`takesBuiltinName`). Every API write to an environment passes
`assertEnvironmentWritable`, which refuses a frozen config and then the
built-in environment, after waiting for boot.

## Architecture

| File                                                 | Holds                                                                                       |
| ---------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| [`tables.ts`](./tables.ts)                           | The one table map: event name to `server.*` table, prefix, typed columns; imports nothing   |
| [`events.ts`](./events.ts)                           | `emitEvent`, `eventsEnabled`, typed `EventAttributes`, JSON and clipping helpers            |
| [`query_event.ts`](./query_event.ts)                 | The stored form of a query's access record and its `publisher.query` attributes             |
| [`log_store.ts`](./log_store.ts)                     | `LogSink`, the store's port (`write`, `prune`, `serverId`)                                  |
| [`local_sink.ts`](./local_sink.ts)                   | `LocalSink`: the DuckDB store, its migration and schema-version check, the batched upserts  |
| [`log_store_exporter.ts`](./log_store_exporter.ts)   | The OpenTelemetry exporter: hold, attach, discard; the dropped and unmapped counters        |
| [`builtin_environment.ts`](./builtin_environment.ts) | The built-in `logs` environment: setup, marker, bundled packages, retention, write refusals |

**Boot.** `setUpLogsEnvironment` runs after the configured environments. It
writes the marker, adds the environment with its `logs` connection, opens
the `LocalSink`, attaches the exporter, starts retention (a prune now and
every six hours, one timer per process) and mounts each enabled bundled
package. `builtinServing` is set once and never cleared, so the name stays
reserved for the boot even if setup throws.

**Persistence.** `LocalSink` writes through the built-in environment's own
`logs` DuckDB connection, because one process holds one DuckDB instance per
file. Every statement is single and atomic on its own, with no cross-table
transaction, since a transaction on a shared connection would take in the
queries running beside it.

**Concurrency.** The exporter, the retention timer and `builtinServing` are
module singletons with no lock. The exporter serializes its own writes
through the promise of the write in flight. The environment itself is added
through the environment store's normal add path (`BuiltinEnvironmentHost`),
under that path's locks.

**Dependencies in:** `service/environment/environment.ts` (type only),
`service/connections/connection_config.ts` (registers the store file as
Publisher-owned), `service/duckdb/duckdb_lockdown.ts` and
`service/core/quoting.ts` (the sink's SQL), `service/core/api_resource.ts`,
`settings`, `logger`, `telemetry`, and the OpenTelemetry packages.

**Dependencies out:** see Interface. The exporter is loaded by
`boot/instrumentation.ts` before the service layer, which is why `tables.ts`
imports nothing and the exporter imports only `tables.ts`, `log_store.ts`,
the logger and telemetry.

**Rule:** an emit site names its attributes through `EventAttributes`. A new
field is one column in `tables.ts` plus one attribute where the event is
emitted. `tables.ts` stays import-free.

## Where to start reading

1. [`tables.ts`](./tables.ts): the events and their columns.
2. [`events.ts`](./events.ts): how an event is emitted.
3. [`log_store_exporter.ts`](./log_store_exporter.ts), then [`local_sink.ts`](./local_sink.ts): how it reaches the store.
4. [`builtin_environment.ts`](./builtin_environment.ts): how the store is served.
