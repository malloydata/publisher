// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The fleets the `tenants`, `scale` and `churn` scenarios serve, under Bun
// (never under k6).
//
// A fleet is many packages over a few TEMPLATES: one generated package per
// size (tiny, small, medium) and per version (publisher.json 1.0.1, 1.0.2 …).
// Every fleet package is registered from its template's directory, so a
// thousand packages cost one generated tree, and Publisher copies each into
// its own server root when it publishes. Data is a pure function of (rows,
// seed), so two servers handed the same data dir serve the same rows: that is
// what makes the old-versus-new comparison like for like.

import { existsSync, mkdirSync, readFileSync, writeFileSync } from "fs";
import path from "path";
import { generatePackage, PRESETS } from "../gen-package.ts";

export type Size = "tiny" | "small" | "medium";
export const SIZES: Size[] = ["tiny", "small", "medium"];

export interface Template {
   size: Size;
   version: string;
   dir: string;
   /** Exported fact sources, the first is the one queries default to. */
   sources: string[];
   reports: string[];
}

export interface TemplateSet {
   rows: Record<Size, number>;
   seed: number;
   versions: number;
   /** templates[size][v] is version 1.0.(v+1). */
   templates: Record<Size, Template[]>;
}

/**
 * Generate (or reuse) one template per size and version under `dataDir`.
 * Reuse needs the same rows, seed and at least as many versions; anything
 * else regenerates, so a stale tree is never measured.
 */
export async function buildTemplates(
   dataDir: string,
   rows: Record<Size, number>,
   versions: number,
   seed: number,
): Promise<TemplateSet> {
   const manifestPath = path.join(dataDir, "templates.json");
   if (existsSync(manifestPath)) {
      const prev = JSON.parse(
         readFileSync(manifestPath, "utf8"),
      ) as TemplateSet;
      if (
         prev.seed === seed &&
         prev.versions >= versions &&
         SIZES.every((s) => prev.rows[s] === rows[s])
      ) {
         return prev;
      }
   }
   mkdirSync(dataDir, { recursive: true });
   const templates = {} as Record<Size, Template[]>;
   for (const size of SIZES) {
      templates[size] = [];
      let dataFrom: string | undefined;
      for (let v = 0; v < versions; v++) {
         const dir = path.join(dataDir, `${size}-v${v + 1}`);
         const version = `1.0.${v + 1}`;
         const gen = await generatePackage({
            dir,
            preset: size,
            rows: rows[size],
            seed,
            name: `fleet-${size}`,
            version,
            dataFrom,
         });
         dataFrom ??= path.join(dir, "data");
         templates[size].push({
            size,
            version,
            dir,
            sources: gen.exportedSources,
            reports: gen.reports,
         });
      }
   }
   const set: TemplateSet = { rows, seed, versions, templates };
   writeFileSync(manifestPath, JSON.stringify(set, null, 2));
   return set;
}

// ── Deterministic choice ──────────────────────────────────────────────────

/** mulberry32: a small seeded PRNG, so a fleet is a function of its seed. */
export function prng(seed: number): () => number {
   let a = seed >>> 0;
   return () => {
      a = (a + 0x6d2b79f5) >>> 0;
      let t = a;
      t = Math.imul(t ^ (t >>> 15), t | 1);
      t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
   };
}

// ── Fleets ────────────────────────────────────────────────────────────────

/** One served package, as the k6 scripts see it (written to a JSON file). */
export interface FleetPackage {
   env: string;
   name: string;
   size: Size;
   location: string;
   modelPath: string;
   source: string;
   report: string;
   /** Share of tenant traffic (all weights sum to 1). */
   weight: number;
   /** In the hot set: the few tenants that carry most of the traffic. */
   hot: boolean;
}

export interface Fleet {
   envs: string[];
   packages: FleetPackage[];
}

const fleetPackage = (
   env: string,
   name: string,
   t: Template,
   weight: number,
   hot: boolean,
): FleetPackage => ({
   env,
   name,
   size: t.size,
   location: t.dir,
   modelPath: "index.malloy",
   source: t.sources[0]!,
   report: t.reports[0]!,
   weight,
   hot,
});

/**
 * Many environments of mixed-size packages, with Zipf-skewed traffic: rank r
 * (a seeded shuffle of every package) gets weight 1/r^skew, so a few tenants
 * are hot and the tail is long and cold. The hot set is the smallest prefix
 * of ranks carrying `hotShare` of the traffic.
 */
export function tenantFleet(
   set: TemplateSet,
   o: {
      envs: number;
      packagesPerEnv: number;
      sizeMix: Record<Size, number>;
      skew: number;
      hotShare: number;
      seed: number;
   },
): Fleet {
   const rand = prng(o.seed);
   const mixTotal = SIZES.reduce((a, s) => a + o.sizeMix[s], 0);
   const pickSize = (): Size => {
      let x = rand() * mixTotal;
      for (const s of SIZES) {
         x -= o.sizeMix[s];
         if (x < 0) return s;
      }
      return "tiny";
   };
   const slots: Array<{ env: string; name: string; size: Size }> = [];
   const envs: string[] = [];
   for (let e = 1; e <= o.envs; e++) {
      const env = `tenant_${String(e).padStart(3, "0")}`;
      envs.push(env);
      for (let p = 1; p <= o.packagesPerEnv; p++) {
         slots.push({
            env,
            name: `pkg_${String(p).padStart(3, "0")}`,
            size: pickSize(),
         });
      }
   }
   // Seeded Fisher–Yates: which packages are hot is random but repeatable.
   const order = slots.map((_, i) => i);
   for (let i = order.length - 1; i > 0; i--) {
      const j = Math.floor(rand() * (i + 1));
      [order[i], order[j]] = [order[j]!, order[i]!];
   }
   const raw = order.map((_, r) => 1 / Math.pow(r + 1, o.skew));
   const total = raw.reduce((a, b) => a + b, 0);
   const weightOf = new Map<number, number>();
   order.forEach((slot, r) => weightOf.set(slot, raw[r]! / total));
   let cum = 0;
   const hot = new Set<number>();
   for (const slot of order) {
      if (cum >= o.hotShare) break;
      hot.add(slot);
      cum += weightOf.get(slot)!;
   }
   return {
      envs,
      packages: slots.map((s, i) =>
         fleetPackage(
            s.env,
            s.name,
            set.templates[s.size][0]!,
            weightOf.get(i)!,
            hot.has(i),
         ),
      ),
   };
}

/** One environment of `count` tiny packages, uniform traffic. */
export function scaleFleet(
   set: TemplateSet,
   env: string,
   count: number,
): Fleet {
   const t = set.templates.tiny[0]!;
   return {
      envs: [env],
      packages: Array.from({ length: count }, (_, i) =>
         fleetPackage(
            env,
            `p${String(i + 1).padStart(5, "0")}`,
            t,
            1 / count,
            i === 0,
         ),
      ),
   };
}

/** A publisher.config.json serving the fleet. */
export function fleetConfig(fleet: Fleet): string {
   return JSON.stringify(
      {
         frozenConfig: false,
         environments: fleet.envs.map((env) => ({
            name: env,
            packages: fleet.packages
               .filter((p) => p.env === env)
               .map((p) => ({ name: p.name, location: p.location })),
            connections: [],
         })),
      },
      null,
      2,
   );
}
