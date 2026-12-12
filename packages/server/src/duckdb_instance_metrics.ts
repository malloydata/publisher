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
            "Open DuckDB instances of the server's main thread, each with its own memory_limit and thread pool. Label: owner ('environment'|'destination'|'package'|'session'|'unscoped'), every owner reported, 0 when it has none. A storage destination's instance is one per destination per environment, whatever its session pool. Every instance is in the main thread, every package sandbox included: package-load worker threads open no DuckDB instance and look each connection up through the main thread.",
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

const sandboxOpens = lazyCounter(
   "publisher_duckdb_sandbox_opens_total",
   "Package DuckDB sandboxes opened, each a new in-memory instance with its own memory_limit, kept until its package version is released. Label: trigger, what looked it up first ('read_databases': the load's probe of the package's .parquet/.csv/.xlsx files | 'named_duckdb': a lookup naming duckdb | 'unnamed_default': a lookup naming no connection | 'connection_route': a REST or MCP call on the package's duckdb connection | 'other').",
);

/** The caller passes one of the closed triggers (package_sandbox_use.ts). */
export function recordPackageSandboxOpen(trigger: string): void {
   sandboxOpens().add(1, { trigger });
}

/** What one memory read of the open DuckDB instances found (duckdb_instance_memory.ts). */
export interface DuckDBMemoryReading {
   /** By owner; an owner whose memory is unknown (no instance has any reading) is absent. */
   bytesByOwner: Map<string, number>;
   /** Instances not read now, by owner, every owner present. */
   unreadByOwner: Map<string, number>;
   /** By `last_query` bucket; `bytes` absent for a bucket with no reading at all. */
   packageSandboxes: Map<string, { count: number; bytes?: number }>;
}

let readMemory: (() => Promise<DuckDBMemoryReading | undefined>) | null = null;

const memoryGauges = lazyInstrument(() => {
   const meter = publisherMeter();
   const bytes = meter.createObservableGauge("publisher_duckdb_memory_bytes", {
      description:
         "Memory DuckDB's buffer manager holds in the server's open DuckDB instances (the sum of memory_usage_bytes over duckdb_memory(), each instance read on its own fresh connection), in bytes. Label: owner ('environment'|'destination'|'package'|'session'|'unscoped'). An owner with no open instance reads 0; an owner none of whose instances has any reading is absent rather than 0, since its memory is unknown (an instance that attached a catalog, DuckLake or MotherDuck, is never read). Read at most once per 10s, starting no instance after 2s: an instance busy with a query, or one the read did not reach in time, counts at its last reading. publisher_duckdb_memory_unread_instances says how much of each owner's sum is stale or missing. It is memory within each instance's memory_limit; DuckDB's fixed per-instance cost is outside it.",
      unit: "By",
   });
   const unread = meter.createObservableGauge(
      "publisher_duckdb_memory_unread_instances",
      {
         description:
            "Open DuckDB instances the last memory read did not read, by owner, every owner reported: counted in publisher_duckdb_memory_bytes at an earlier reading (busy with a query, past the read's budget, or a failed read) or not at all (a catalog, dead, closing). Non-zero says that owner's bytes are stale or partial.",
      },
   );
   const sandboxes = meter.createObservableGauge(
      "publisher_duckdb_package_sandboxes",
      {
         description:
            "Open package DuckDB sandboxes. Label: last_query, when a sandbox on the instance last served a query ('never': only its own upkeep, meaning setup, the load, the data-file probe, compiles and Publisher's value-index reads | 'under_1h' | 'over_1h'), every bucket reported.",
      },
   );
   const sandboxBytes = meter.createObservableGauge(
      "publisher_duckdb_package_sandbox_memory_bytes",
      {
         description:
            "publisher_duckdb_memory_bytes{owner=\"package\"} split by when each sandbox last served a query. Label: last_query ('never'|'under_1h'|'over_1h'); a bucket whose sandboxes have no reading at all is absent.",
         unit: "By",
      },
   );
   meter.addBatchObservableCallback(
      async (result) => {
         let reading: DuckDBMemoryReading | undefined;
         try {
            reading = await readMemory?.();
         } catch {
            // A scrape must not fail on these gauges; they report nothing this time.
            return;
         }
         if (!reading) return;
         for (const [owner, value] of reading.bytesByOwner) {
            result.observe(bytes, value, { owner });
         }
         for (const [owner, count] of reading.unreadByOwner) {
            result.observe(unread, count, { owner });
         }
         for (const [lastQuery, entry] of reading.packageSandboxes) {
            result.observe(sandboxes, entry.count, { last_query: lastQuery });
            if (entry.bytes !== undefined) {
               result.observe(sandboxBytes, entry.bytes, {
                  last_query: lastQuery,
               });
            }
         }
      },
      [bytes, unread, sandboxes, sandboxBytes],
   );
   return bytes;
});

/** `publisher_duckdb_memory_bytes` and the package sandbox gauges, from `read` at each scrape. */
export function observeDuckDBMemory(
   read: () => Promise<DuckDBMemoryReading | undefined>,
): void {
   readMemory = read;
   memoryGauges();
}
