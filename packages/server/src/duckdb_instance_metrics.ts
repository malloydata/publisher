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
   "Attempts to retire a connection and replace it after its DuckDB instance died or its open was refused while the dead instance drained.",
);

const refusals = lazyCounter(
   "publisher_duckdb_refusals_total",
   "Answers refused because a DuckDB instance was being replaced, was lost for good, lost its DuckLake catalog, or its connection's own setup crashes it, over REST and MCP. Label: reason, the wire reason code the caller received ('CONNECTION_REPLACING'|'CONNECTION_UNRECOVERABLE'|'CONNECTION_SETUP_CRASHED'|'STORE_UNRECOVERABLE').",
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

/** The caller passes the wire `reason` code the refusal answered with. */
export function recordDuckDBRefusal(reason: string): void {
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

let observedInstances: (() => Map<string, number>) | null = null;

const instancesGauge = lazyInstrument(() => {
   const gauge = publisherMeter().createObservableGauge(
      "publisher_duckdb_instances",
      {
         description:
            "Open DuckDB instances of the server's main thread, each with its own memory_limit and thread pool. Label: owner ('environment'|'destination'|'package'|'session'|'unscoped'), every owner reported, 0 when it has none. A storage destination's instance is one per destination per environment, whatever its session pool, and all of them are in the main thread; package-load worker threads hold their own sandboxes, which are not counted.",
      },
   );
   gauge.addCallback((result) => {
      let counts: Map<string, number>;
      try {
         counts = observedInstances?.() ?? new Map();
      } catch {
         // A scrape must not fail on this gauge; it reports nothing this time.
         return;
      }
      for (const [owner, count] of counts) {
         result.observe(count, { owner });
      }
   });
   return gauge;
});

/** `publisher_duckdb_instances`, read from `count` at each scrape. */
export function observeDuckDBInstances(count: () => Map<string, number>): void {
   observedInstances = count;
   instancesGauge();
}
