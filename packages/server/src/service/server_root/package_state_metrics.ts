// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { LoadedEnvironmentsReader } from "./environment_ports";
import { lazyCounter, lazyInstrument, publisherMeter } from "../../telemetry";

export type ReloadTrigger = "rest" | "mcp" | "watch";
type ReloadOutcome = "success" | "failed" | "cancelled";

const reloads = lazyCounter(
   "publisher_package_reloads_total",
   "Package reloads. Labels: trigger ('rest'|'mcp'|'watch'), outcome ('success'|'failed'|'cancelled'). A failed reload leaves the previous model serving, marked stale in /status; a cancelled one is a reload its client went away from, which also leaves the previous model serving.",
);

export function recordPackageReload(
   trigger: ReloadTrigger,
   outcome: ReloadOutcome,
): void {
   reloads().add(1, { trigger, outcome });
}

let observedStore: LoadedEnvironmentsReader | null = null;

/** What each `state` of `publisher_packages` counts; docs/configuration.md quotes it. */
export const PACKAGES_GAUGE_DESCRIPTION =
   "Package copies and packages by state, summed over environments. Label: state. 'serving' counts each unversioned package copy plus each loaded published version, whether or not its models are in memory, so two loaded versions of one package count 2. 'failed' counts packages whose load failed. 'stale' counts packages serving an older model than their files: a reload failed, or a recompile kept a file's last good model because a table under it changed. A stale package also counts as serving.";

const packagesGauge = lazyInstrument(() => {
   const gauge = publisherMeter().createObservableGauge("publisher_packages", {
      description: PACKAGES_GAUGE_DESCRIPTION,
   });
   gauge.addCallback((result) => {
      if (!observedStore) return;
      let serving = 0;
      let failed = 0;
      let stale = 0;
      for (const environment of observedStore.getLoadedEnvironments()) {
         serving += environment.countServingCopies();
         failed += environment.getFailedPackages().size;
         stale += environment.getStaleCompileErrors().size;
      }
      result.observe(serving, { state: "serving" });
      result.observe(failed, { state: "failed" });
      result.observe(stale, { state: "stale" });
   });
   return gauge;
});

/**
 * `publisher_packages{state}`: how many packages are serving, failed to load,
 * or serving an older model than their files (a reload failed, or a recompile
 * kept a file's last good model because a table under it changed), read from
 * the store's in-memory state at each scrape. `serving` counts compiled copies in memory:
 * each unversioned copy and each loaded published version, so two loaded
 * versions of one package count twice. A package that is both loaded and stale
 * counts under both, matching how /status lists it.
 */
export function observePackageStates(store: LoadedEnvironmentsReader): void {
   observedStore = store;
   packagesGauge();
}
