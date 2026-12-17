// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How much each deprecated feature is still used: the evidence for deleting
 * it, or for not deleting it yet.
 *
 * Each feature is counted inside the seam that keeps it alive, so deleting the
 * seam deletes its counting, and its value here goes with it:
 *
 * - A request: a Console page load on a `dashboards/<name>` or
 *   `notebooks/<name>` alias of a report, counted by the server's app
 *   fallback (`service/legacy_report_views.ts`; not under a development
 *   server, where Vite serves the app); a query carrying `filterParams` or
 *   `bypassFilters` (`filter_deprecation.ts`), on REST and MCP alike; and a
 *   `PATCH …/packages/{pkg}`, counted in its controller
 *   (`PackageController.updatePackage`) so the environment and project paths
 *   count alike.
 * - A package load or reload: per package that sets `explores`,
 *   `queryableSources` or the no-longer-read `agents` in publisher.json, per
 *   package with a root `skills/` that no declared skill set reads, per `.malloynb` file, and per source
 *   that declares `#(filter)` annotations (`service/deprecated/*`).
 * - A run: each build instruction whose ignored `destination` names a
 *   managed connection's stored table (`build_instruction_destination`,
 *   service/materialization/run/materialization_service.ts), and each
 *   extract's build instruction that names its generation by the deprecated
 *   `extract.generation` alone (`extract_generation`, at the run's create).
 * - A startup: each deprecated setting name in use, a variable, flag or file
 *   key the configuration design renamed, as `config:<old name>` (server.ts).
 *
 * Lazily created for the same reason as {@link ./query_cap_metrics}.
 */

import { lazyCounter, resetInstrumentsForTesting } from "./telemetry";
import { assertTestSeam } from "./test_seam";

export type DeprecatedFeature =
   | "console_alias"
   | "malloynb"
   | "explores"
   | "queryable_sources"
   | "agents"
   | "skills_dir"
   | "filter_annotation"
   | "filter_params"
   | "bypass_filters"
   | "package_patch"
   | "environment_reload"
   | "build_instruction_destination"
   | "extract_generation"
   | "extract_generation_entry"
   | `config:${string}`;

const counter = lazyCounter(
   "publisher_deprecated_usage_total",
   "Uses of a deprecated feature: a request to a legacy route or carrying a legacy parameter, or a package load or reload that uses one. Labels: feature.",
);

/** `count` uses of a deprecated feature. */
export function recordDeprecatedUsage(
   feature: DeprecatedFeature,
   count = 1,
): void {
   if (count <= 0) return;
   counter().add(count, { feature });
}

/**
 * How many lineages {@link firstDeprecationLog} remembers. Past it the oldest
 * is forgotten, so a long-lived process with many packages logs a lineage
 * again at worst, and never grows without bound.
 */
const LOGGED_LINEAGES_MAX = 4096;

/** The lineages a deprecation was logged for, oldest first. */
const loggedLineages = new Set<string>();

/**
 * Whether this is the first time the process sees `lineage` (a deprecation's
 * code and what it is about), so a deprecation repeated on every run, bind
 * or reload is logged once. Remembered for the process's life, within
 * {@link LOGGED_LINEAGES_MAX}; counting stays per use.
 */
export function firstDeprecationLog(lineage: readonly string[]): boolean {
   const key = JSON.stringify(lineage);
   if (loggedLineages.has(key)) return false;
   if (loggedLineages.size >= LOGGED_LINEAGES_MAX) {
      const oldest = loggedLineages.values().next().value;
      if (oldest !== undefined) loggedLineages.delete(oldest);
   }
   loggedLineages.add(key);
   return true;
}

/**
 * Drop the memoized instrument so a test can install a fresh MeterProvider,
 * and forget which lineages were logged.
 */
export function resetDeprecatedUsageMetricsForTest(): void {
   assertTestSeam("resetDeprecatedUsageMetricsForTest");
   resetInstrumentsForTesting();
   loggedLineages.clear();
}
