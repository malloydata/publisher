// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { logger } from "../../logger";
import { lazyCounter, lazyInstrument, publisherMeter } from "../../telemetry";

// Node's network errors for a server that cannot be reached or dropped the
// connection.
const NETWORK_CODES = new Set([
   "ECONNREFUSED",
   "ECONNRESET",
   "ENOTFOUND",
   "EAI_AGAIN",
   "ETIMEDOUT",
   "EHOSTUNREACH",
   "ENETUNREACH",
   "EPIPE",
]);

// SQLSTATEs for "the server is not taking connections": class 08 (connection
// exception) and the shutdown codes in class 57.
const SERVER_CODES = /^(08|57P0[1-3])/;

/**
 * Whether `err` means the catalog's Postgres could not be reached, as opposed
 * to a query it received and refused (a constraint, a missing table, a wrong
 * password). Only the first is an outage readiness waits out.
 */
export function isConnectionFailure(err: unknown): boolean {
   if (!(err instanceof Error)) return false;
   const code = (err as { code?: unknown }).code;
   if (typeof code === "string") {
      if (NETWORK_CODES.has(code) || SERVER_CODES.test(code)) return true;
   }
   // pg's own: a connect that timed out, a session the server closed, a
   // statement past its deadline (query_timeout) on a session that stopped
   // carrying traffic without closing, and any query on a session after it
   // reported a connection error.
   return /timeout exceeded when trying to connect|Connection terminated|Query read timeout|encountered a connection error and is not queryable/i.test(
      err.message,
   );
}

const unreachableCounter = lazyCounter(
   "publisher_catalog_unreachable_total",
   "Times the Postgres catalog (catalog.url) became unreachable; readiness fails until it answers again.",
);

let gaugeState: () => boolean = () => true;
const reachableGauge = lazyInstrument(() => {
   const gauge = publisherMeter().createObservableGauge(
      "publisher_catalog_reachable",
      {
         description:
            "1 while the Postgres catalog (catalog.url) answers, 0 while it cannot be reached. Absent without catalog.url.",
      },
   );
   gauge.addCallback((observation) => {
      observation.observe(gaugeState() ? 1 : 0);
   });
   return gauge;
});

/**
 * Whether the Postgres catalog answers, from the outcome of its queries and
 * pings. Each change is logged once: `catalog_unreachable` at warn when it
 * stops answering, `catalog_reachable` at info when it answers again.
 */
export class CatalogReachability {
   private up = true;

   get reachable(): boolean {
      return this.up;
   }

   /** Report this state on `publisher_catalog_reachable`. */
   observe(): void {
      gaugeState = () => this.up;
      reachableGauge();
   }

   succeeded(): void {
      if (this.up) return;
      this.up = true;
      logger.info("The Postgres catalog answers again; ready", {
         code: "catalog_reachable",
      });
   }

   failed(err: unknown): void {
      if (!isConnectionFailure(err) || !this.up) return;
      this.up = false;
      unreachableCounter().add(1);
      logger.warn(
         "The Postgres catalog (catalog.url) cannot be reached; not ready until it answers",
         {
            code: "catalog_unreachable",
            cause: (err as { code?: unknown }).code ?? (err as Error).message,
         },
      );
   }
}
