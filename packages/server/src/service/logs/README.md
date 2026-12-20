# Logs

The server's own event log. Publisher emits typed **events** (one per query,
MCP tool call, built source and build run) as OpenTelemetry log records. When
`logs.enabled` is on, it keeps them in a **logs store**, a DuckDB file under
`publisher_data/logs/`, and serves that store as the built-in **`logs`
environment**. That is an `Environment` (server-domain's aggregate,
[§1.1](../../../../../docs/design/server-domain.md#11-the-tree-sd-k-d1)) that comes from
neither the config nor publisher.db and is set up afresh on every boot. The
user-facing contract is [`docs/local-state.md`, "The logs store"](../../../../../docs/local-state.md#the-logs-store).
The query event is the [access record](../../../../../docs/access-record.md)
without its secrets.

## The model

**Event.** A name from `EVENT_TABLES` (`tables.ts`): `publisher.query`,
`publisher.tool_call`, `publisher.build` or `publisher.build_run`. Each name maps
to one `server.*` table and an attribute prefix, and a column's attribute is
`<prefix>.<column>`. `tables.ts` is the one definition: the store's DDL and the
exporter's cast both read it, and `EventAttributes<N>` types an emit site
against the columns. `emitEvent` (`events.ts`) stamps an `event.id` UUID and
never throws to its caller. It emits only when something takes events: the store
(`logs.enabled`) or an OTLP collector (`OTEL_EXPORTER_OTLP_ENDPOINT`).
`logs.enabled` gates the store and never the collector.

**The query event** (`query_event.ts`) is the access record minus the
`#(secure)` given values, with the error reduced to its code, because a driver
can quote a value back in its message. `QueryRecord` is declared here rather
than imported, since `access_record.ts` is the emitter.

**The logs store** is a `LogSink` (`log_store.ts`), which has a `serverId`, a
`write` (an upsert by `event_id`) and a `prune` that deletes `server.*` rows only.
`LocalSink` (`local_sink.ts`) is the one implementation. It writes through the
built-in environment's own `logs` DuckDB connection, because one process holds
one DuckDB instance per file. Every statement is single and atomic on its own,
with no cross-table transaction, since a transaction on a shared connection would
take in the queries running beside it. The store carries a schema version
(`STORE_SCHEMA_VERSION`, `STORE_COMPATIBLE_WITH`) in `logs_meta`. A newer
server adds columns, and an older server refuses a store it cannot read
(`LogStoreSchemaError`), which becomes the environment's load error.

**The exporter** (`log_store_exporter.ts`) is registered when the
OpenTelemetry SDK starts, before any store exists. Its lifecycle runs from
_holding_ (up to `MAX_HELD_ROWS`, with overflow counted in
`publisher_logs_dropped_total`) to either _attached_ (`attach(sink)` writes the
held rows first, and then writes one batch at a time, in order) or _discarded_
(`discard()` when no store opens in this process). It is a process singleton
(`logStoreExporter()`).

**The built-in environment** (`builtin_environment.ts`). `setUpLogsEnvironment`
runs after the configured environments. It writes the `.publisher-builtin` marker,
adds the environment with its `logs` connection, opens the `LocalSink`, attaches
the exporter, starts retention (a prune now and every six hours, one timer per
process) and mounts each enabled bundled package (`logs-package/`). A directory
without the marker belongs to someone else and is never taken over
(`builtinDirectoryOwner`), so a configured environment named `logs` in any case
wins (`takesBuiltinName`). `builtinServing` is set once and never cleared, so the
name stays reserved for the boot even if setup throws. Every API write to an
environment passes `assertEnvironmentWritable`, which refuses a frozen config and
then the built-in environment, after waiting for boot.

State and locks: the exporter, the retention timer and `builtinServing` are
module singletons with no lock. The exporter serializes its own writes through
the promise of the write in flight. The environment itself is added through the
environment store's normal add path (`BuiltinEnvironmentHost`), under that
path's locks.

## Map

| File                     | Holds                                                                                       |
| ------------------------ | ------------------------------------------------------------------------------------------- |
| `tables.ts`              | The one table map: event name to `server.*` table, prefix, typed columns; imports nothing   |
| `events.ts`              | `emitEvent`, `eventsEnabled`, typed `EventAttributes`, JSON and clipping helpers            |
| `query_event.ts`         | The stored form of a query's access record and its `publisher.query` attributes             |
| `log_store.ts`           | `LogSink`, the store's port (`write`, `prune`, `serverId`)                                  |
| `local_sink.ts`          | `LocalSink`: the DuckDB store, its migration and schema-version check, the batched upserts  |
| `log_store_exporter.ts`  | The OpenTelemetry exporter: hold, attach, discard; the dropped and unmapped counters        |
| `builtin_environment.ts` | The built-in `logs` environment: setup, marker, bundled packages, retention, write refusals |

## Seams

- **Depends on:** `service/environment/environment.ts` (type only), the environment store
  through `BuiltinEnvironmentHost`, `service/connections/connection_config.ts` (registers
  the store file as Publisher-owned), `service/duckdb/duckdb_lockdown.ts` and
  `service/core/quoting.ts` (the sink's SQL), `settings`, `logger`, `telemetry.ts`.
- **Depended on by:** `instrumentation.ts` (the exporter, loaded before the
  service layer, which is why `tables.ts` imports nothing and the exporter
  imports only it, the logger and telemetry); `service/governance/access_record.ts`,
  `mcp/register_tool.ts`, `service/materialization/run/run_telemetry.ts` and
  `service/environment/environment.ts` (emitting events); `service/server_root/environment_store.ts`
  (setup); the controllers, `usecases/connections.ts`, `health.ts` and
  `mcp/tools/get_context_levels.ts` (the write refusal and built-in checks).
- **Rule:** an emit site names its attributes through `EventAttributes`. A new
  field is one column in `tables.ts` plus one attribute where the event is
  emitted. `tables.ts` stays import-free.
