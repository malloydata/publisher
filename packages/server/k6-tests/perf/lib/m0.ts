// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The memory cost of a loaded version: the 0.30.0 plan's M0 measurement
// (issue #2454, "Measure first"), under Bun. One package is published as V
// versions, the server is restarted warm, and versions are loaded one by one;
// at each step (1, 10, 50, 100 …) the runner records RSS, heap and external
// memory. The slope over the steps is what one more loaded version costs, and
// that per-version figure is what a cap on loaded versions
// (`packageLoad.maxLoadedVersions`, the plan's D2) is sized from.
//
// Shapes, as #2454 names them:
//   identical   every version the same files; only publisher.json's version differs
//   changed     each version also changes one model file (a source added to model_01)
//   bound       a manifest bound: not measured here, since the generated
//               packages declare no materialization (docs/load-test.md)

import { cpSync, existsSync, readFileSync, rmSync, writeFileSync } from "fs";
import path from "path";
import { generatePackage } from "../gen-package.ts";

export const M0_SHAPES = ["identical", "changed"] as const;
export type M0Shape = (typeof M0_SHAPES)[number];

/** Fact rows of an M0 package: memory per version is about models, not data. */
export const M0_ROWS = 1_000;

export interface M0Versions {
   preset: string;
   shape: M0Shape;
   /** dirs[k] publishes version 1.0.(k+1). */
   dirs: string[];
   source: string;
}

/**
 * `count` version directories of one generated package, reused when present.
 * Each is a full copy (data included), since Publisher copies a version's tree
 * into its own root when it publishes it.
 */
export async function m0Versions(
   dataDir: string,
   preset: string,
   shape: M0Shape,
   count: number,
   seed: number,
): Promise<M0Versions> {
   const root = path.join(dataDir, `m0-${preset}-r${M0_ROWS}-s${seed}`);
   const base = path.join(root, "base");
   const marker = path.join(base, ".generated.json");
   let source: string;
   if (existsSync(marker)) {
      source = (JSON.parse(readFileSync(marker, "utf8")) as { source: string })
         .source;
   } else {
      rmSync(base, { recursive: true, force: true });
      const gen = await generatePackage({
         dir: base,
         preset,
         rows: M0_ROWS,
         seed,
         name: `m0-${preset}`,
         version: "1.0.1",
      });
      source = gen.exportedSources[0]!;
      writeFileSync(marker, JSON.stringify({ source }));
   }
   const dirs: string[] = [];
   for (let k = 1; k <= count; k++) {
      const dir = path.join(root, shape, `v${k}`);
      dirs.push(dir);
      if (existsSync(path.join(dir, "publisher.json"))) continue;
      cpSync(base, dir, {
         recursive: true,
         filter: (src) => path.basename(src) !== ".generated.json",
      });
      const pj = path.join(dir, "publisher.json");
      const meta = JSON.parse(readFileSync(pj, "utf8")) as Record<
         string,
         unknown
      >;
      meta.version = `1.0.${k}`;
      writeFileSync(pj, JSON.stringify(meta, null, 2) + "\n");
      if (shape === "changed" && k > 1) {
         const model = path.join(dir, "model_01.malloy");
         writeFileSync(
            model,
            readFileSync(model, "utf8") +
               `\nsource: ${source}_v${k} is ${source} extend {\n  dimension: build_tag is 'v${k}'\n}\n`,
         );
      }
   }
   return { preset, shape, dirs, source };
}

export interface M0Point {
   /** Versions asked to be loaded at this step. */
   versions: number;
   /** Versions /status reports loaded. */
   loaded: number;
   rssBytes: number;
   heapBytes?: number;
   /** RSS less the JS heap (publisher_memory_native_bytes): native and external. */
   externalBytes?: number;
   /** Wall time to load the versions added since the previous step. */
   loadMs: number;
}

export interface M0Result {
   preset: string;
   shape: M0Shape;
   points: M0Point[];
   /** Memory after a warm start, before any version is loaded. */
   idle: Omit<M0Point, "versions" | "loadMs">;
   /** Least-squares slope over the points: bytes per loaded version. */
   perVersion: { rss?: number; heap?: number; external?: number };
   publishMs: number;
   failures: string[];
}

/** Least-squares slope of y over x; undefined with fewer than two distinct x. */
export function slope(
   xs: number[],
   ys: Array<number | undefined>,
): number | undefined {
   const pts = xs
      .map((x, i) => [x, ys[i]] as const)
      .filter((p): p is readonly [number, number] => p[1] !== undefined);
   if (new Set(pts.map((p) => p[0])).size < 2) return undefined;
   const mx = pts.reduce((a, p) => a + p[0], 0) / pts.length;
   const my = pts.reduce((a, p) => a + p[1], 0) / pts.length;
   let num = 0;
   let den = 0;
   for (const [x, y] of pts) {
      num += (x - mx) * (y - my);
      den += (x - mx) ** 2;
   }
   return num / den;
}

/** Memory budgets a D2 default is read off against (bytes). */
export const D2_BUDGETS = [512, 1024, 2048, 4096].map((m) => m * 2 ** 20);

/** Loaded versions that fit `budget` at `perVersion` bytes each. */
export const versionsWithin = (
   budget: number,
   perVersion: number | undefined,
): number | undefined =>
   perVersion === undefined || perVersion <= 0
      ? undefined
      : Math.floor(budget / perVersion);

/**
 * Count versions /status reports loaded, for one environment and package:
 * /status lists a versioned package once per version it holds, each entry
 * with `loaded`.
 */
export function loadedVersions(
   status: unknown,
   env: string,
   pkg: string,
): number {
   const envs = (status as { environments?: unknown[] }).environments ?? [];
   let n = 0;
   for (const e of envs as Array<Record<string, unknown>>) {
      if (e.name !== env) continue;
      for (const p of (e.packages ?? []) as Array<Record<string, unknown>>) {
         if (p.name === pkg && p.loaded === true) n++;
      }
   }
   return n;
}
