// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { logs, SeverityNumber } from "@opentelemetry/api-logs";
import { randomUUID } from "crypto";
import { errorCodeOf } from "../../error_code";
import { logger } from "../../logger";
import { externalEnv, settings } from "../../settings";
import {
   type ColumnType,
   EVENT_ID_ATTRIBUTE,
   EVENT_TABLES,
   type EventName,
   EVENTS_LOGGER,
} from "./tables";

export type { EventName } from "./tables";

/** The attribute value a column of each type takes. A `json` column takes its JSON text. */
interface ColumnValue {
   varchar: string;
   boolean: boolean;
   integer: number;
   bigint: number;
   double: number;
   timestamptz: string;
   json: string;
   "varchar[]": string[];
}

type Columns<N extends EventName> = (typeof EVENT_TABLES)[N]["columns"][number];
type Prefix<N extends EventName> = (typeof EVENT_TABLES)[N]["prefix"];

/**
 * The attributes of event `name`: one per column of its table, named
 * `<prefix>.<column>` and typed by the column. Derived from EVENT_TABLES, so
 * an emit site cannot name an attribute no column takes. Absent (or
 * undefined, or null) stores null; zero is kept.
 */
export type EventAttributes<N extends EventName> = {
   [C in Columns<N> as `${Prefix<N>}.${C["name"]}`]?:
      | ColumnValue[C["type"] & ColumnType]
      | null;
};

/**
 * Whether anything takes an event: the logs store (`logs.enabled`) or an
 * OTLP collector. An emit site that does work to build its attributes checks
 * this first.
 */
export function eventsEnabled(): boolean {
   return (
      settings.get("logs.enabled") ||
      Boolean(externalEnv("OTEL_EXPORTER_OTLP_ENDPOINT"))
   );
}

/**
 * Emit one OpenTelemetry log record named `name` on the `publisher.events`
 * logger, with `attributes` and an `event.id` (a UUID). The SDK stamps it with
 * the active span's trace and span ids. Returns at once and never throws.
 * Emitted when something takes it: the logs store (`logs.enabled`) or an
 * OTLP collector. `logs.enabled` gates only the store, never the collector.
 */
export function emitEvent<N extends EventName>(
   name: N,
   attributes: EventAttributes<N>,
): void {
   try {
      if (!eventsEnabled()) return;
      const kept: Record<string, string | number | boolean | string[]> = {};
      for (const [key, value] of Object.entries(attributes)) {
         if (value !== undefined && value !== null) {
            kept[key] = value as string | number | boolean | string[];
         }
      }
      kept[EVENT_ID_ATTRIBUTE] = randomUUID();
      logs.getLogger(EVENTS_LOGGER).emit({
         eventName: name,
         severityNumber: SeverityNumber.INFO,
         severityText: "INFO",
         body: name,
         attributes: kept,
      });
   } catch (error) {
      try {
         logger.warn("Event not emitted", {
            event: name,
            code: errorCodeOf(error),
         });
      } catch {
         // An event never fails its caller.
      }
   }
}

/** `value` as a `json` column's attribute: its JSON text, or undefined when it has none. */
export function jsonAttribute(value: unknown): string | undefined {
   if (value === undefined) return undefined;
   try {
      return JSON.stringify(value);
   } catch {
      return undefined;
   }
}

/** Text cut at `max` characters, and whether it was cut. */
export function clipped(
   text: string,
   max: number,
): { text: string; clipped: boolean } {
   return text.length > max
      ? { text: text.slice(0, max), clipped: true }
      : { text, clipped: false };
}
