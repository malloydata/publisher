// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { type EventAttributes, jsonAttribute } from "./events";

/**
 * The access record's fields the event reads. Declared here, not imported,
 * because access_record.ts emits the event and calls this module.
 */
export interface QueryRecord {
   environment: string;
   package: string;
   version?: string;
   modelPath?: string;
   connection?: string;
   queryName?: string;
   requestedSource?: string;
   source?: string;
   adHoc: boolean;
   caller?: string;
   outcome: string;
   status: number;
   durationMs: number;
   executionTimeMs?: number;
   rowCount?: number;
   scannedBytes?: number;
   servedFrom?: string | null;
   mode?: string;
   decision?: string;
   shape?: { key?: string };
   givenNames?: string[];
   error?: string;
   secureGivens?: unknown;
}

/**
 * An error's text with every quoted string and number replaced by `?`, so a
 * literal the driver quoted back (a secure given's value in a row filter)
 * is not kept. Both quote styles go: BigQuery quotes a value with double
 * quotes. A Malloy position (`line 1:30`) outside a quoted string is kept:
 * it says where the error is, not what a value was.
 */
export function redactErrorLiterals(text: string): string {
   return text
      .replace(/'(?:[^']|'')*'/g, "?")
      .replace(/"(?:[^"\\]|\\.)*"/g, "?")
      .replace(
         /(\bline \d+:\d+\b)|\b\d+(?:\.\d+)?\b/g,
         (_match, position: string | undefined) => position ?? "?",
      );
}

/**
 * The record as the logs store keeps it, and as the event record carries it
 * to a collector: without the `#(secure)` given values, and with the error's
 * literals redacted. The `Access record` log line keeps both, for audit.
 */
export function storedRecordOf<R extends QueryRecord>(
   record: R,
): Omit<R, "secureGivens"> {
   const { secureGivens: _secure, ...kept } = record;
   return kept.error === undefined
      ? kept
      : { ...kept, error: redactErrorLiterals(kept.error) };
}

/**
 * The `publisher.query` event's attributes: one per `server.query` column,
 * from the stored record (no secure given values, error literals redacted).
 * Absent is not zero: a field the record lacks is left out.
 */
export function queryEventAttributes(
   record: QueryRecord,
): EventAttributes<"publisher.query"> {
   const stored = storedRecordOf(record);
   return {
      "publisher.access.environment": stored.environment,
      "publisher.access.package": stored.package,
      "publisher.access.version": stored.version,
      "publisher.access.model_path": stored.modelPath,
      "publisher.access.connection": stored.connection,
      "publisher.access.query_name": stored.queryName,
      "publisher.access.requested_source": stored.requestedSource,
      "publisher.access.source": stored.source,
      "publisher.access.ad_hoc": stored.adHoc,
      "publisher.access.caller": stored.caller,
      "publisher.access.outcome": stored.outcome,
      "publisher.access.status": stored.status,
      "publisher.access.duration_ms": Math.round(stored.durationMs),
      "publisher.access.execution_time_ms": roundedOrUndefined(
         stored.executionTimeMs,
      ),
      "publisher.access.row_count": stored.rowCount,
      "publisher.access.scanned_bytes": stored.scannedBytes,
      "publisher.access.served_from": stored.servedFrom,
      "publisher.access.mode": stored.mode,
      "publisher.access.decision": stored.decision,
      "publisher.access.shape_key": stored.shape?.key,
      "publisher.access.given_names": stored.givenNames,
      "publisher.access.error": stored.error,
      "publisher.access.record": jsonAttribute(stored),
   };
}

function roundedOrUndefined(value: number | undefined): number | undefined {
   return value === undefined ? undefined : Math.round(value);
}
