// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What entity fingerprinting costs a package load (#1727), under Bun. Every
// load plans the package's entities, and for each `#(index)` dimension that
// plan compiles one fingerprint query; only `GET …/entities` reads the
// result. The `scale` scenario publishes the same generated package many
// times under new names, once with no `#(index)` and once with the indexable
// dimensions tagged, and reads two things per load:
//
//   publisher_package_load_phase_duration_ms   _sum and _count deltas per phase
//                                              (worker, entities, index_upstreams,
//                                              total): the load's own stage times
//   "Package entities computed" (info log)     fingerprintedDimensions and
//                                              workerPlanMs: the entities plan
//                                              the worker ran, fingerprint
//                                              compiles included
//
// The difference between the two variants is what the fingerprints cost.

import { readFileSync } from "fs";

export const FINGERPRINT_VARIANTS = ["plain", "indexed"] as const;
export type FingerprintVariant = (typeof FINGERPRINT_VARIANTS)[number];

/** Indexable dimensions the `indexed` variant tags (all four fixed ones). */
export const INDEXED_DIMENSIONS = 4;

export const LOAD_PHASES = [
   "worker",
   "entities",
   "index_upstreams",
   "total",
] as const;

export interface FingerprintResult {
   preset: string;
   variant: FingerprintVariant;
   loads: number;
   failures: string[];
   /** Mean wall time of one publish (the load included), client-side. */
   publishMeanMs: number;
   /** Mean per load of each phase, from the histogram's _sum/_count deltas. */
   phaseMeanMs: Partial<Record<(typeof LOAD_PHASES)[number], number>>;
   /** Means over the "Package entities computed" log lines of these loads. */
   fingerprintedDimensions?: number;
   workerPlanMs?: number;
}

/**
 * Sum and count of `family`'s histogram for one `phase` label, from a
 * Prometheus text exposition. The exporter may add a unit suffix to the
 * family name, so any name that starts with it matches.
 */
export function phaseHistogram(
   text: string,
   family: string,
   phase: string,
): { sum: number; count: number } {
   let sum = 0;
   let count = 0;
   for (const line of text.split("\n")) {
      if (!line.startsWith(family) || !line.includes(`phase="${phase}"`)) {
         continue;
      }
      const name = line.slice(0, line.indexOf("{"));
      const value = Number(line.slice(line.lastIndexOf(" ") + 1));
      if (!Number.isFinite(value)) continue;
      if (name.endsWith("_sum")) sum += value;
      else if (name.endsWith("_count")) count += value;
   }
   return { sum, count };
}

/**
 * The "Package entities computed" log lines of `packages` in a server log
 * written in the readable format (`info: <message> {json}`), colours or not.
 */
export function entitiesLogLines(
   logFile: string,
   packages: Set<string>,
): Array<{ fingerprintedDimensions: number; workerPlanMs: number }> {
   const out: Array<{ fingerprintedDimensions: number; workerPlanMs: number }> =
      [];
   let text = "";
   try {
      text = readFileSync(logFile, "utf8");
   } catch {
      return out;
   }
   // eslint-disable-next-line no-control-regex
   for (const raw of text.replace(/\x1b\[[0-9;]*m/g, "").split("\n")) {
      if (!raw.includes("Package entities computed")) continue;
      const brace = raw.indexOf("{");
      if (brace < 0) continue;
      try {
         const o = JSON.parse(raw.slice(brace)) as Record<string, unknown>;
         if (!packages.has(String(o.packageName))) continue;
         out.push({
            fingerprintedDimensions: Number(o.fingerprintedDimensions ?? 0),
            workerPlanMs: Number(o.workerPlanMs ?? 0),
         });
      } catch {
         // A line cut by the writer: skipped.
      }
   }
   return out;
}

export const mean = (xs: number[]): number | undefined =>
   xs.length === 0 ? undefined : xs.reduce((a, b) => a + b, 0) / xs.length;
