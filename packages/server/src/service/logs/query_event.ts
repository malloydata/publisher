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
   errorCode?: string;
   secureGivens?: unknown;
}

/**
 * The record as the logs store keeps it, and as the event record carries it
 * to a collector: without the `#(secure)` given values, and with the error
 * as its code only. A driver can quote a value back in its message (a secure
 * given's value in a row filter) in any quoting, so no message is kept; the
 * `Access record` log line keeps it, for audit.
 */
export function storedRecordOf<R extends QueryRecord>(
   record: R,
): Omit<R, "secureGivens" | "error"> {
   const { secureGivens: _secure, error: _error, ...kept } = record;
   return kept;
}

/**
 * The `publisher.query` event's attributes: one per `server.query` column,
 * from the stored record (no secure given values, the error as its code).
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
      "publisher.access.error": stored.errorCode,
      "publisher.access.record": jsonAttribute(stored),
   };
}

function roundedOrUndefined(value: number | undefined): number | undefined {
   return value === undefined ? undefined : Math.round(value);
}
