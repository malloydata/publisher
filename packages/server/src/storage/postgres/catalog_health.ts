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

/** Where the store's records live: publisher.db, or a Postgres database (store.postgresUrl). */
export type StoreBackend = "duckdb" | "postgres";

const unreachableCounter = lazyCounter(
   "publisher_store_unreachable_total",
   "Times the store's Postgres database (store.postgresUrl) became unreachable; readiness fails until it answers again. Labelled by backend and seeded at 0 for the store in use, so it is always 0 on publisher.db.",
);

let storeBackend: StoreBackend | null = null;
let storeReachable: () => boolean = () => true;
const storeGauges = lazyInstrument(() => {
   const meter = publisherMeter();
   const backend = meter.createObservableGauge("publisher_store_backend", {
      description:
         "1, labelled with where the store's records live: duckdb (publisher.db) or postgres (store.postgresUrl).",
   });
   backend.addCallback((observation) => {
      if (storeBackend) observation.observe(1, { backend: storeBackend });
   });
   const reachable = meter.createObservableGauge("publisher_store_reachable", {
      description:
         "1 while the store answers, 0 while its Postgres database (store.postgresUrl) cannot be reached; always 1 on publisher.db. Labelled by backend.",
   });
   reachable.addCallback((observation) => {
      if (storeBackend) {
         observation.observe(storeReachable() ? 1 : 0, {
            backend: storeBackend,
         });
      }
   });
   return { backend, reachable };
});

/**
 * Report which backend the store is on, and how to read whether it answers,
 * on `publisher_store_backend` and `publisher_store_reachable`, and seed
 * `publisher_store_unreachable_total` at 0 for it: emitted for either
 * backend, so one alert reads every server and an absent series means only
 * a scrape that failed.
 */
export function recordStoreBackend(
   backend: StoreBackend,
   reachable: () => boolean = () => true,
): void {
   storeBackend = backend;
   storeReachable = reachable;
   storeGauges();
   unreachableCounter().add(0, { backend });
}

/**
 * Whether the store's Postgres database answers, from the outcome of its
 * queries and pings. Each change is logged once: `store_unreachable` at warn
 * when it stops answering, `store_reachable` at info when it answers again.
 */
export class CatalogReachability {
   private up = true;

   get reachable(): boolean {
      return this.up;
   }

   succeeded(): void {
      if (this.up) return;
      this.up = true;
      logger.info("The store's Postgres database answers again; ready", {
         code: "store_reachable",
      });
   }

   failed(err: unknown): void {
      if (!isConnectionFailure(err) || !this.up) return;
      this.up = false;
      unreachableCounter().add(1, { backend: "postgres" });
      logger.warn(
         "The store's Postgres database (store.postgresUrl) cannot be reached; not ready until it answers",
         {
            code: "store_unreachable",
            cause: (err as { code?: unknown }).code ?? (err as Error).message,
         },
      );
   }
}
