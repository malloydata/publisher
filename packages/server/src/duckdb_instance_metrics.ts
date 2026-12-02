// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Telemetry for DuckDB instances a fatal error invalidated: how often one
 * dies, how many are kept for good, how many connections are replaced, and
 * what callers were refused. Every label is a closed code, never free text.
 * A leaf over telemetry, so the death module and the error table can record
 * without a cycle.
 */

import { lazyCounter, lazyInstrument, publisherMeter } from "./telemetry";

/** Why a dead instance was kept for good. */
export type DuckDBAbandonCause =
   | "catalog"
   | "failed_disconnect"
   | "failed_close";

/** What a refused caller was told: the error's `kind`. */
export type DuckDBRefusalKind =
   | "duckdb_instance_replacing"
   | "duckdb_instance_unrecoverable"
   | "store_unrecoverable"
   | "ducklake_catalog_unavailable";

const deaths = lazyCounter(
   "publisher_duckdb_instance_deaths_total",
   "DuckDB instances a fatal (INTERNAL or FATAL) error invalidated.",
);

const abandons = lazyCounter(
   "publisher_duckdb_instance_abandons_total",
   "DuckDB instances kept for good because DuckDB cannot free them safely. Label: cause ('catalog'|'failed_disconnect'|'failed_close'). Past the cap, the connection is held down until a restart (/status unrecoverable).",
);

const replacements = lazyCounter(
   "publisher_duckdb_instance_replacements_total",
   "Connections replaced with a fresh one after their DuckDB instance died or their open was refused while it drained.",
);

const refusals = lazyCounter(
   "publisher_duckdb_refusals_total",
   "Answers refused because a DuckDB instance was being replaced, was lost for good, or lost its DuckLake catalog. Label: reason (the error kind: 'duckdb_instance_replacing'|'duckdb_instance_unrecoverable'|'store_unrecoverable'|'ducklake_catalog_unavailable').",
);

export function recordDuckDBInstanceDeath(): void {
   deaths().add(1);
}

export function recordDuckDBInstanceAbandon(cause: DuckDBAbandonCause): void {
   abandons().add(1, { cause });
}

export function recordDuckDBReplacement(): void {
   replacements().add(1);
}

export function recordDuckDBRefusal(reason: DuckDBRefusalKind): void {
   refusals().add(1, { reason });
}

let observedAbandoned: (() => number) | null = null;

const abandonedGauge = lazyInstrument(() => {
   const gauge = publisherMeter().createObservableGauge(
      "publisher_duckdb_abandoned_instances",
      {
         description:
            "Dead DuckDB instances kept for good, each a leaked pool and buffers. Past a small cap, the connection that died is held down until a restart.",
      },
   );
   gauge.addCallback((result) => {
      if (observedAbandoned) result.observe(observedAbandoned());
   });
   return gauge;
});

/** `publisher_duckdb_abandoned_instances`, read from `count` at each scrape. */
export function observeDuckDBAbandonedInstances(count: () => number): void {
   observedAbandoned = count;
   abandonedGauge();
}
