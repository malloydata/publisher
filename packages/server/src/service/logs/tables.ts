// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The one definition of the logs store's `server.*` tables: which event fills
 * each, its columns and their types. The store's DDL and the exporter's cast
 * both read it. An event's attribute for a column is the event's prefix and
 * the column name (`publisher.access.status` fills `server.query.status`), so
 * a new field is one entry here and one attribute where the event is emitted.
 *
 * Loaded by the instrumentation entry point, before the service layer, so it
 * imports nothing.
 */

export type ColumnType =
   | "varchar"
   | "boolean"
   | "integer"
   | "bigint"
   | "double"
   | "timestamptz"
   | "json"
   | "varchar[]";

export interface Column {
   name: string;
   type: ColumnType;
}

export interface EventTable {
   /** `schema.table` in the store. */
   table: string;
   /** The attribute prefix: a column's attribute is `<prefix>.<column>`. */
   prefix: string;
   columns: readonly Column[];
}

// Keeps each name and type literal, so EventAttributes can check an emit
// site's attribute names and value types against the columns. NoInfer stops
// the table's `Column` type from widening T back to every ColumnType.
const c = <N extends string, T extends ColumnType>(
   name: N,
   type: T,
): { readonly name: N; readonly type: NoInfer<T> } => ({ name, type });

/** The logger every event is emitted on; the exporter ignores every other one. */
export const EVENTS_LOGGER = "publisher.events";

/** The attribute `emitEvent` adds to every event, which becomes `event_id`. */
export const EVENT_ID_ATTRIBUTE = "event.id";

export const EVENT_TABLES = {
   "publisher.query": {
      table: "server.query",
      prefix: "publisher.access",
      columns: [
         c("environment", "varchar"),
         c("package", "varchar"),
         c("version", "varchar"),
         c("model_path", "varchar"),
         c("connection", "varchar"),
         c("query_name", "varchar"),
         c("requested_source", "varchar"),
         c("source", "varchar"),
         c("ad_hoc", "boolean"),
         c("caller", "varchar"),
         c("outcome", "varchar"),
         c("status", "integer"),
         c("duration_ms", "bigint"),
         c("execution_time_ms", "bigint"),
         c("row_count", "bigint"),
         c("scanned_bytes", "bigint"),
         c("served_from", "varchar"),
         c("mode", "varchar"),
         c("decision", "varchar"),
         c("shape_key", "varchar"),
         c("given_names", "varchar[]"),
         c("error", "varchar"),
         c("record", "json"),
      ],
   },
   "publisher.tool_call": {
      table: "server.tool_call",
      prefix: "publisher.tool_call",
      columns: [
         c("tool", "varchar"),
         c("outcome", "varchar"),
         c("duration_ms", "bigint"),
         c("caller", "varchar"),
         c("client_tool_use_id", "varchar"),
         c("request_id", "varchar"),
         c("arguments", "varchar"),
         c("arguments_clipped", "boolean"),
         c("result_chars", "bigint"),
      ],
   },
   "publisher.build": {
      table: "server.build",
      prefix: "publisher.build",
      columns: [
         c("run_id", "varchar"),
         c("environment", "varchar"),
         c("package", "varchar"),
         c("version", "varchar"),
         c("run_mode", "varchar"),
         c("source_entity_id", "varchar"),
         c("source_name", "varchar"),
         c("kind", "varchar"),
         c("tier", "varchar"),
         c("physical_table", "varchar"),
         c("method", "varchar"),
         c("outcome", "varchar"),
         c("failure_class", "varchar"),
         c("reason", "varchar"),
         c("duration_ms", "bigint"),
         c("rows", "bigint"),
         c("bytes_read", "bigint"),
         c("refresh", "varchar"),
         c("stored_table", "json"),
      ],
   },
   "publisher.build_run": {
      table: "server.build_run",
      prefix: "publisher.build_run",
      columns: [
         c("run_id", "varchar"),
         c("environment", "varchar"),
         c("package", "varchar"),
         c("version", "varchar"),
         c("event", "varchar"),
         c("mode", "varchar"),
         c("trigger", "varchar"),
         c("source_count", "bigint"),
         c("outcome", "varchar"),
         c("duration_ms", "bigint"),
         c("counts", "json"),
      ],
   },
} as const satisfies Record<string, EventTable>;

export type EventName = keyof typeof EVENT_TABLES;

/**
 * The columns every `server.*` table carries before its own, filled from the
 * log record rather than its attributes.
 */
export const COMMON_COLUMNS: readonly Column[] = [
   c("event_id", "varchar"),
   c("recorded_at", "timestamptz"),
   c("trace_id", "varchar"),
   c("span_id", "varchar"),
   c("server_id", "varchar"),
   c("origin", "varchar"),
];

/** The `server.*` tables, each named once: what migrations create and retention prunes. */
export const SERVER_TABLES: readonly string[] = Object.values(EVENT_TABLES).map(
   (t) => t.table,
);

/** The attribute that fills `column` of `name`'s table. */
export function attributeOf(name: EventName, column: string): string {
   return `${EVENT_TABLES[name].prefix}.${column}`;
}
