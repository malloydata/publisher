// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The OpenTelemetry log exporter that writes Publisher's events to the logs
 * store. It is registered when the SDK starts (instrumentation.ts), before the
 * store exists, so it holds rows until {@link LogStoreExporter.attach} gives it
 * the store, or {@link LogStoreExporter.discard} says no store will open in
 * this process. The SDK's batch processor is the queue in front of it.
 *
 * Loaded by the instrumentation entry point, before the service layer: it
 * imports only the table map, the logger and the telemetry helpers.
 */

import { ExportResultCode, type ExportResult } from "@opentelemetry/core";
import type {
   LogRecordExporter,
   ReadableLogRecord,
} from "@opentelemetry/sdk-logs";
import { logger } from "../../logger";
import { lazyCounter } from "../../telemetry";
import type { LogSink, Row } from "./log_store";
import {
   type Column,
   EVENT_ID_ATTRIBUTE,
   EVENT_TABLES,
   type EventName,
   EVENTS_LOGGER,
} from "./tables";

/** Rows held while the store is not open yet; past this, new rows are dropped and counted. */
export const MAX_HELD_ROWS = 10_000;

const droppedRows = lazyCounter(
   "publisher_logs_dropped_total",
   "Event rows the logs store did not keep. Labels: reason ('store_not_open' held past the limit before the store opened, 'write_failed' a write to the store failed). Rows dropped because no store opens in this process are not counted.",
);
const unmappedEvents = lazyCounter(
   "publisher_logs_unmapped_total",
   "Event records on the publisher.events logger whose name no logs table takes. Labels: event.",
);

interface PendingRow {
   table: string;
   row: Row;
}

export class LogStoreExporter implements LogRecordExporter {
   private sink: LogSink | undefined;
   /** Set when no store will open in this process: rows are dropped, not held. */
   private discarding = false;
   private held: PendingRow[] = [];
   /** The write in flight, so writes run one at a time and in order. */
   private writing: Promise<void> = Promise.resolve();
   private readonly warned = new Set<string>();

   export(
      records: ReadableLogRecord[],
      done: (result: ExportResult) => void,
   ): void {
      const rows = this.rowsOf(records);
      if (rows.length === 0) {
         done({ code: ExportResultCode.SUCCESS });
         return;
      }
      const sink = this.sink;
      if (!sink) {
         if (!this.discarding) this.hold(rows);
         done({ code: ExportResultCode.SUCCESS });
         return;
      }
      this.write(sink, rows).then((ok) =>
         done({
            code: ok ? ExportResultCode.SUCCESS : ExportResultCode.FAILED,
         }),
      );
   }

   /** Waits for the writes in flight. */
   async forceFlush(): Promise<void> {
      await this.writing;
   }

   async shutdown(): Promise<void> {
      await this.forceFlush();
   }

   /**
    * Give the exporter its store, once it is open. Rows held until now are
    * written first. A second call replaces the store.
    */
   attach(sink: LogSink): Promise<void> {
      this.sink = sink;
      this.discarding = false;
      const held = this.held;
      this.held = [];
      return held.length > 0
         ? this.write(sink, held).then(() => undefined)
         : this.writing;
   }

   /**
    * No store will open in this process (logs off, a check run, a configured
    * or stored `logs` environment, or a setup that failed): stop writing, drop
    * the rows held so far, and drop every later row instead of holding it.
    */
   discard(): void {
      this.sink = undefined;
      this.held = [];
      this.discarding = true;
   }

   private hold(rows: PendingRow[]): void {
      const room = Math.max(0, MAX_HELD_ROWS - this.held.length);
      this.held.push(...rows.slice(0, room));
      const dropped = rows.length - Math.min(room, rows.length);
      if (dropped > 0) droppedRows().add(dropped, { reason: "store_not_open" });
   }

   /** Writes `rows`, grouped by table, after the write before it. True when every row landed. */
   private write(sink: LogSink, rows: PendingRow[]): Promise<boolean> {
      const run = this.writing.then(async () => {
         const byTable = new Map<string, Row[]>();
         for (const { table, row } of rows) {
            const list = byTable.get(table) ?? [];
            list.push({ ...row, server_id: sink.serverId });
            byTable.set(table, list);
         }
         let ok = true;
         for (const [table, tableRows] of byTable) {
            try {
               await sink.write(table, tableRows);
            } catch (error) {
               ok = false;
               droppedRows().add(tableRows.length, { reason: "write_failed" });
               // The code only: a DuckDB message can quote the INSERT's
               // values. Imported here, not at the top: this module loads in
               // the instrumentation preload, before the service layer.
               const { errorCodeOf } = await import("../../error_code");
               logger.error("Logs store write failed; the rows are dropped", {
                  table,
                  rows: tableRows.length,
                  code: errorCodeOf(error),
               });
            }
         }
         return ok;
      });
      this.writing = run.then(() => undefined);
      return run;
   }

   private rowsOf(records: readonly ReadableLogRecord[]): PendingRow[] {
      const rows: PendingRow[] = [];
      for (const record of records) {
         if (record.instrumentationScope.name !== EVENTS_LOGGER) continue;
         const name = record.eventName ?? "";
         if (!Object.hasOwn(EVENT_TABLES, name)) {
            unmappedEvents().add(1, { event: name });
            continue;
         }
         rows.push(this.rowOf(name as EventName, record));
      }
      return rows;
   }

   private rowOf(name: EventName, record: ReadableLogRecord): PendingRow {
      const { table, prefix, columns } = EVENT_TABLES[name];
      const attributes = record.attributes;
      const spanContext = record.spanContext;
      const row: Row = {
         event_id: stringOrNull(attributes[EVENT_ID_ATTRIBUTE]),
         recorded_at: new Date(
            record.hrTime[0] * 1000 + record.hrTime[1] / 1e6,
         ).toISOString(),
         trace_id: spanContext?.traceId ?? null,
         span_id: spanContext?.spanId ?? null,
         origin: "local",
      };
      for (const column of columns as readonly Column[]) {
         const attribute = `${prefix}.${column.name}`;
         row[column.name] = this.cast(
            name,
            attribute,
            column,
            attributes[attribute],
         );
      }
      return { table, row };
   }

   /** `value` as `column` takes it, or null; a wrong type warns once per event and attribute. */
   private cast(
      name: string,
      attribute: string,
      column: Column,
      value: unknown,
   ): unknown {
      if (value === undefined || value === null) return null;
      if (fits(column, value)) return value;
      const key = `${name} ${attribute}`;
      if (!this.warned.has(key)) {
         this.warned.add(key);
         logger.warn("Event attribute has the wrong type; stored as null", {
            event: name,
            attribute,
            expected: column.type,
            got: Array.isArray(value) ? "array" : typeof value,
         });
      }
      return null;
   }
}

function stringOrNull(value: unknown): string | null {
   return typeof value === "string" ? value : null;
}

function fits(column: Column, value: unknown): boolean {
   switch (column.type) {
      case "varchar":
      case "json":
      case "timestamptz":
         return typeof value === "string";
      case "boolean":
         return typeof value === "boolean";
      case "integer":
      case "bigint":
         return typeof value === "number" && Number.isSafeInteger(value);
      case "double":
         return typeof value === "number" && Number.isFinite(value);
      case "varchar[]":
         return (
            Array.isArray(value) && value.every((v) => typeof v === "string")
         );
   }
}

const EXPORTER_SLOT = Symbol.for("publisher.logs.exporter");

/**
 * The process's one exporter. Kept on `globalThis` because the server ships
 * as two bundles that can both load this module (`--preload
 * instrumentation.mjs` with `server.mjs`): each bundle has its own copy of
 * this module, and the SDK must hold the same object the store attaches to.
 */
export function logStoreExporter(): LogStoreExporter {
   const slot = globalThis as { [EXPORTER_SLOT]?: LogStoreExporter };
   slot[EXPORTER_SLOT] ??= new LogStoreExporter();
   return slot[EXPORTER_SLOT];
}
