// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Per-load phase timing for package loads.
 *
 * Splits a load into Malloy compile vs. connection schema fetches, which are
 * tuned very differently (worker sizing vs. warehouse round-trips). The worker
 * measures them (see `service/package/load/rpc_wait_accountant.ts`).
 *
 * Labels: `status` only, never the package name, to bound cardinality;
 * per-package latency belongs to traces.
 *
 * Lazy: instruments created before `setGlobalMeterProvider` bind to a NoOp
 * meter (https://github.com/open-telemetry/opentelemetry-js/issues/3505).
 */

import { AsyncLocalStorage } from "node:async_hooks";
import {
   lazyCounter,
   lazyHistogram,
   resetInstrumentsForTesting,
} from "./telemetry";
import { assertTestSeam } from "./test_seam";

/**
 * Load-duration buckets (ms), shared by every load-timing histogram. OTel's
 * defaults stop at 10 s, leaving the slow tail worth seeing in `+Inf`; these
 * reach 5 minutes.
 */
export const LOAD_DURATION_BUCKETS_MS = [
   1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10_000, 30_000, 60_000,
   120_000, 300_000,
];

/** Bucket boundaries for the per-load schema-fetch count. */
const SCHEMA_FETCH_COUNT_BUCKETS = [0, 1, 2, 5, 10, 25, 50, 100, 250, 500];

/**
 * Terminal status of a package load, matching `malloy_package_load_duration`'s
 * `status` label. The phase histograms never see `pool_unavailable` or
 * `database_busy`, which fail before the worker returns timings.
 * `policy_rejected` is split from `error` because it is the author's problem
 * (a gate refused what compiled models declared, or publisher.json is
 * unusable), not the server's; `database_busy` because it is neither: the
 * package's database had no room for a schema read, and a later load may pass.
 */
export type PackageLoadStatus =
   | "success"
   | "compilation_error"
   | "policy_rejected"
   | "pool_unavailable"
   | "database_busy"
   // A DuckDB instance a fatal error invalidated: being replaced (a retry passes), or lost until a restart.
   | "connection_replacing"
   | "connection_unrecoverable"
   | "error";

/** Phase timings a single package load reports (subset of the total). */
interface PackageLoadPhaseTimings {
   /**
    * Ceiling on Malloy compile CPU (compile region minus schema-fetch wait),
    * including the work the worker does for the main thread.
    */
   compileDurationMs: number;
   /** Wall-clock awaiting proxied connection schema fetches. */
   schemaFetchDurationMs: number;
   /** Number of proxied connection schema fetches the load drove. */
   schemaFetchCount: number;
}

const compileDuration = lazyHistogram(
   "malloy_package_load_compile_duration",
   "Per-load Malloy compile time (compile region minus proxied schema-fetch wait; a ceiling on compile CPU), including the build plan, render-tag results and pre-aggregation companions the worker prepares for the main thread. Label: status.",
   { buckets: LOAD_DURATION_BUCKETS_MS },
);
const schemaFetchDuration = lazyHistogram(
   "malloy_package_load_schema_fetch_duration",
   "Per-load wall-clock awaiting proxied connection schema fetches. Label: status.",
   { buckets: LOAD_DURATION_BUCKETS_MS },
);
const schemaFetches = lazyHistogram(
   "malloy_package_load_schema_fetches",
   "Per-load count of proxied connection schema fetches. Label: status.",
   { unit: "", buckets: SCHEMA_FETCH_COUNT_BUCKETS },
);

/** Record one load's phase breakdown; only for a load the worker returned timings for. */
export function recordPackageLoadPhases(
   timings: PackageLoadPhaseTimings,
   status: PackageLoadStatus,
): void {
   const attrs = { status };
   compileDuration().record(timings.compileDurationMs, attrs);
   schemaFetchDuration().record(timings.schemaFetchDurationMs, attrs);
   schemaFetches().record(timings.schemaFetchCount, attrs);
}

/**
 * The stages of a package load. `malloy_package_load_duration` stops before
 * report discovery and the build plan, so it reads under the time a caller
 * waits; these cover the whole load, main-thread tail included.
 *
 * - `worker`: the package-load worker's job (manifest, compile, extraction) as
 *   the main thread waits for it, with the database scan it overlaps.
 * - `hydrate`: building the main thread's Models from the worker's output,
 *   and checking their persist names.
 * - `render_validation`: render-tag validation of every model.
 * - `discovery`: reading the package's reports.
 * - `lint`: linting them.
 * - `build_plan`: applying the persist build plan the worker derived, or
 *   deriving it here when the worker left it at its soft deadline.
 * - `entities`: extracting what each model declares for an indexer (served
 *   at `GET …/entities`), its `#(index)` fingerprint queries included.
 * - `total`: the load end to end, as `Package.create` runs it.
 *
 * Each is wall-clock time. The main-thread stages yield to the event loop as
 * they go (see `event_loop_yield.ts`), so they include the requests served
 * meanwhile.
 */
export type PackageLoadPhase =
   | "worker"
   | "hydrate"
   | "render_validation"
   | "discovery"
   | "lint"
   | "build_plan"
   | "entities"
   | "index_upstreams"
   | "total";

const phaseDuration = lazyHistogram(
   "publisher_package_load_phase_duration_ms",
   "Per-load wall-clock time of each stage of a successful package load, main-thread stages included. Label: phase (worker, hydrate, render_validation, discovery, lint, build_plan, entities, index_upstreams, total). index_upstreams is the build plan's `indexes`: recording each #(index) fingerprint's build IDs, wherever the entities were planned, plus mapping them onto the plan.",
   { buckets: LOAD_DURATION_BUCKETS_MS },
);

/**
 * Record the stage durations of one successful load. A stage that did not run
 * is left out rather than recorded as zero.
 */
export function recordPackageLoadPhaseDurations(
   durations: Partial<Record<PackageLoadPhase, number>>,
): void {
   for (const [phase, ms] of Object.entries(durations)) {
      if (ms === undefined) continue;
      phaseDuration().record(ms, { phase });
   }
}

const loadDuration = lazyHistogram(
   "malloy_package_load_duration",
   "Time taken to load a Malloy package. Labels: malloy.package, status.",
   { buckets: LOAD_DURATION_BUCKETS_MS },
);

/** Record one load up to where its models are ready, or one that failed. */
export function recordPackageLoad(
   packageName: string,
   status: PackageLoadStatus,
   durationMs: number,
): void {
   loadDuration().record(durationMs, { "malloy.package": packageName, status });
}

/** What one load spends its time on, added up as it runs. */
class PackageLoadTimes {
   readonly phases: Partial<Record<PackageLoadPhase, number>> = {};
   schemaFetches = 0;
   schemaFetchMs = 0;
   /** The part of {@link schemaFetchMs} that a worker's job waited for. */
   private fetchMsOfWorker = 0;
   private fetching = 0;
   private fetchingSince = 0;
   private working = 0;
   private readonly started = performance.now();
   /** From the start to where the models are ready; undefined before that. */
   readyMs: number | undefined;

   /** The models are compiled and validated; what follows only describes them. */
   modelsReady(): void {
      this.readyMs = performance.now() - this.started;
   }

   /** Runs `run`, and adds its time to `phase`. */
   async time<T>(phase: PackageLoadPhase, run: () => Promise<T>): Promise<T> {
      const started = performance.now();
      if (phase === "worker") this.working++;
      try {
         return await run();
      } finally {
         if (phase === "worker") this.working--;
         this.add(phase, performance.now() - started);
      }
   }

   add(phase: PackageLoadPhase, ms: number): void {
      this.phases[phase] = (this.phases[phase] ?? 0) + ms;
   }

   /** Runs reads of schemas; the time of two at once counts once. */
   async fetch<T>(run: () => Promise<T>): Promise<T> {
      if (this.fetching++ === 0) this.fetchingSince = performance.now();
      try {
         return await run();
      } finally {
         if (--this.fetching === 0) {
            const ms = performance.now() - this.fetchingSince;
            this.schemaFetchMs += ms;
            if (this.working > 0) this.fetchMsOfWorker += ms;
         }
      }
   }

   /** The worker's time without its waits for schemas; undefined where no worker ran. */
   get compileMs(): number | undefined {
      const { worker } = this.phases;
      return worker && Math.max(0, worker - this.fetchMsOfWorker);
   }
}

const timesOfLoad = new AsyncLocalStorage<PackageLoadTimes>();

/** The times of the package load that this runs in. */
export const packageLoadTimes = (): PackageLoadTimes | undefined =>
   timesOfLoad.getStore();

/**
 * Runs the load of one package and records what it took: a failed one by the
 * status that `statusOf` gives, with no stages.
 */
export async function measurePackageLoad<T>(
   packageName: string,
   statusOf: (error: unknown) => PackageLoadStatus,
   load: () => Promise<T>,
): Promise<T> {
   const times = new PackageLoadTimes();
   const started = performance.now();
   let status: PackageLoadStatus = "success";
   try {
      return await timesOfLoad.run(times, load);
   } catch (error) {
      status = statusOf(error);
      throw error;
   } finally {
      const total = performance.now() - started;
      // A load that finds its models on disk ends once they are ready.
      const ready = status === "success" ? times.readyMs : undefined;
      recordPackageLoad(packageName, status, ready ?? total);
      const { compileMs } = times;
      if (compileMs !== undefined) {
         recordPackageLoadPhases(
            {
               compileDurationMs: compileMs,
               schemaFetchDurationMs: times.schemaFetchMs,
               schemaFetchCount: times.schemaFetches,
            },
            status,
         );
      }
      if (status === "success") {
         recordPackageLoadPhaseDurations({ ...times.phases, total });
      }
   }
}

const entitiesFindings = lazyCounter(
   "publisher_package_entities_findings_total",
   "Annotations a package load warned about and left out of its entities because an index cannot honor them, one per declaration. Label: reason (multiple_required_filters, parameterized_source, required_filter_missing_dimension, required_filter_non_public_dimension).",
);

/** Count a load's annotations an index cannot honor, one per reason code. */
export function recordEntitiesFindings(reasons: readonly string[]): void {
   for (const reason of reasons) entitiesFindings().add(1, { reason });
}

/**
 * What the extraction leaves out of a load's entities rather than failing it:
 * a model file whose extraction threw (it reports an error instead), an
 * `#(index)` dimension whose fingerprint query did not compile (it reports no
 * fingerprint).
 */
export type EntitiesDegradation = "file_extract_failed" | "fingerprint_failed";

/** Where {@link recordEntitiesDegraded} puts what it is told, on a thread that has no metrics. */
const degradedOfListing = new AsyncLocalStorage<EntitiesDegradation[]>();

/** Runs `run` with each degradation it would count put in `into`, for the main thread to record. */
export function collectEntitiesDegraded<T>(
   into: EntitiesDegradation[],
   run: () => T,
): T {
   return degradedOfListing.run(into, run);
}

const entitiesDegraded = lazyCounter(
   "publisher_package_entities_degraded_total",
   "Parts of a load's entities the extraction left out instead of failing the load. Label: kind (file_extract_failed, fingerprint_failed).",
);

export function recordEntitiesDegraded(kind: EntitiesDegradation): void {
   const listed = degradedOfListing.getStore();
   if (listed) {
      listed.push(kind);
      return;
   }
   entitiesDegraded().add(1, { kind });
}

const indexUpstreamsUnknown = lazyCounter(
   "publisher_index_upstreams_unknown_total",
   "#(index) dimensions a load lists in its build plan's `indexes` with `readsSourceEntityIds: null` (re-embed after every run), one per dimension. Label: reason (threw, digest_missing, build_id, composite, unmatched, unresolved_root, unresolved_source, depth_limit, not_planned).",
);

/** Count a load's indexed dimensions whose upstreams are not known, one per reason. */
export function recordIndexUpstreamsUnknown(reasons: readonly string[]): void {
   for (const reason of reasons) indexUpstreamsUnknown().add(1, { reason });
}

/** Test-only: drop cached instruments so a fresh `MeterProvider` captures emissions. */
export function resetPackageLoadMetricsForTesting(): void {
   assertTestSeam("resetPackageLoadMetricsForTesting");
   resetInstrumentsForTesting();
}

/**
 * How a dry-run publish ended: `loaded`, the package would publish; `refused`,
 * the publish would answer 4xx; `backpressure`, memory pressure refused to load
 * it (503), which says nothing about the package; `at_capacity`, the server was
 * already running as many dry runs as it runs at once (503); `failed`, any other
 * server-side failure.
 */
export type PackageDryRunOutcome =
   | "loaded"
   | "refused"
   | "backpressure"
   | "at_capacity"
   | "failed";

const dryRunDuration = lazyHistogram(
   "publisher_package_dry_run_duration",
   "One `POST …/packages?dryRun=true`: download, load and publish checks, with nothing installed. Label: outcome (loaded = the package would publish; refused = the publish would answer 4xx; backpressure = memory pressure refused the load; at_capacity = as many dry runs as the server runs at once already running; failed = any other server-side failure).",
   { buckets: LOAD_DURATION_BUCKETS_MS },
);

/** Record one dry-run publish by how it ended. */
export function recordPackageDryRun(
   outcome: PackageDryRunOutcome,
   durationMs: number,
): void {
   dryRunDuration().record(durationMs, { outcome });
}

const operationDuration = {
   reload: lazyHistogram(
      "publisher_package_reload_duration_ms",
      "One in-place package reload: recompiling a package from the files on disk. Label: outcome ('success'|'failed'; a failed reload leaves the previous model serving).",
      { buckets: LOAD_DURATION_BUCKETS_MS },
   ),
   install: lazyHistogram(
      "publisher_package_install_duration_ms",
      "One package install: download, load and swap, for the reinstall a reload does for a package an earlier release installed from a location. Label: outcome ('success'|'failed').",
      { buckets: LOAD_DURATION_BUCKETS_MS },
   ),
};

/** Run a package reload or install, recording how long it took and whether it threw. */
export async function measurePackageOperation<T>(
   operation: keyof typeof operationDuration,
   run: () => Promise<T>,
): Promise<T> {
   const started = performance.now();
   let outcome: "success" | "failed" = "failed";
   try {
      const result = await run();
      outcome = "success";
      return result;
   } finally {
      operationDuration[operation]().record(performance.now() - started, {
         outcome,
      });
   }
}
