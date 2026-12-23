// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The memory cost of a loaded version: the 0.30.0 plan's M0 measurement
// (issue #2454, "Measure first"), under Bun. One package is published as V
// versions, the server is restarted warm, and versions are loaded one by one;
// at each step (1, 10, 50, 100 …) the runner records RSS, heap and external
// memory. The slope over the steps is what one more loaded version costs, and
// that per-version figure sizes the byte budget on loaded versions
// (`packageLoad.loadedVersionsMaxBytes`, the plan's D27).
//
// Shapes, the first, second and last as #2454 names them:
//   identical   every version the same files; only publisher.json's version differs
//   changed     each version also changes one model file (a source added to model_01)
//   unbound     identical versions that also declare materialized rollups, none built
//   bound       the same, each version bound to a manifest naming its rollups' tables,
//               so bound less unbound is what a binding costs

import { DuckDBInstance } from "@duckdb/node-api";
import { cpSync, existsSync, readFileSync, rmSync, writeFileSync } from "fs";
import path from "path";
import { generatePackage } from "../gen-package.ts";
import type { HeapProbe } from "./heap-probe.ts";

export const M0_SHAPES = ["identical", "changed", "unbound", "bound"] as const;
export type M0Shape = (typeof M0_SHAPES)[number];

/** Fact rows of an M0 package: memory per version is about models, not data. */
export const M0_ROWS = 1_000;

export interface M0Versions {
   preset: string;
   shape: M0Shape;
   /** dirs[k] publishes version 1.0.(k+1). */
   dirs: string[];
   source: string;
   /** Every exported fact source. */
   sources: string[];
   /** The rollups' tables, for a manifest to name; only `unbound` and `bound` have them. */
   tables: RollupTable[];
   /** The environment connections the versions read. */
   connections: object[];
}

/** A materialized rollup and the table a manifest binds it to. */
export interface RollupTable {
   source: string;
   /** As the connection names it. */
   table: string;
   columns: { name: string; type: string }[];
}

/** Grouping keys of the rollups. */
const ROLLUP_KEYS = ["status", "channel", "quantity", "store_id"];

/**
 * The connection the rollups and their tables are on, shared by every version
 * as a warehouse is. Its setup creates the tables in memory: a bind reads
 * their collations from the catalog, so a parquet path would not bind, and the
 * server's connections may not open a database file outside a package.
 */
const ROLLUP_SETUP = [
   "ATTACH IF NOT EXISTS ':memory:' AS m0_db",
   `CREATE TABLE IF NOT EXISTS m0_db.main.fact AS
 SELECT ['new', 'paid', 'shipped', 'returned'][1 + i % 4] AS status,
        ['web', 'store', 'phone'][1 + i % 3] AS channel,
        (1 + i % 9)::INTEGER AS quantity, (i % 20)::INTEGER AS store_id
 FROM range(1000) t(i)`,
   ...ROLLUP_KEYS.map(
      (key) => `CREATE TABLE IF NOT EXISTS m0_db.main.rollup_by_${key} AS
 SELECT ${key}, count(*) AS order_count, sum(quantity) AS units
 FROM m0_db.main.fact GROUP BY ALL`,
   ),
];

const ROLLUP_CONNECTION = {
   name: "m0_wh",
   type: "duckdb",
   duckdbConnection: { setupSQL: ROLLUP_SETUP.join(";\n") + ";" },
};

/** Write mat.malloy into a generated package, and describe its rollups' tables. */
async function addRollups(dir: string): Promise<RollupTable[]> {
   const rollups = ROLLUP_KEYS.map((key) => ({
      key,
      name: `rollup_by_${key}`,
   }));
   writeFileSync(
      path.join(dir, "mat.malloy"),
      rollups
         .map(
            (r) => `
#(materialize) name="m0_${r.name}"
source: ${r.name} is m0_wh.table('m0_db.main.fact') -> {
  group_by: ${r.key}
  aggregate:
    order_count is count()
    units is quantity.sum()
}
`,
         )
         .join(""),
   );
   // The published surface is index.malloy's, so it exports the rollups too.
   const names = rollups.map((r) => r.name).join(", ");
   const index = path.join(dir, "index.malloy");
   writeFileSync(
      index,
      readFileSync(index, "utf8").replace(
         /^export \{ /m,
         () => `import { ${names} } from "mat.malloy"\n\nexport { ${names}, `,
      ),
   );
   const db = await DuckDBInstance.create(":memory:");
   const c = await db.connect();
   const tables: RollupTable[] = [];
   try {
      for (const sql of ROLLUP_SETUP) await c.run(sql);
      for (const r of rollups) {
         const described = await c.runAndReadAll(
            `DESCRIBE m0_db.main.${r.name}`,
         );
         tables.push({
            source: r.name,
            table: `m0_db.main.${r.name}`,
            columns: described.getRowObjects().map((d) => ({
               name: String(d.column_name),
               type: String(d.column_type),
            })),
         });
      }
   } finally {
      c.closeSync();
      db.closeSync();
   }
   return tables;
}

/**
 * The manifest a host would send for one version: each planned rollup's entry
 * names its table and the column contract its build recorded.
 */
export function m0Manifest(
   plan: {
      sources?: Record<string, { name?: string; sourceEntityId?: string }>;
   },
   tables: RollupTable[],
): object {
   const entries: Record<string, object> = {};
   for (const src of Object.values(plan.sources ?? {})) {
      const table = tables.find((t) => t.source === src.name);
      if (!table || !src.sourceEntityId) continue;
      entries[src.sourceEntityId] = {
         sourceEntityId: src.sourceEntityId,
         sourceName: table.source,
         physicalTableName: table.table,
         connectionName: "m0_wh",
         nativeSchema: table.columns,
         contract: {
            v: 1,
            dialect: "",
            columns: table.columns.map((c) => ({
               name: c.name,
               nativeType: c.type,
               collation: null,
               compare: "exact",
               gateExact: true,
            })),
         },
      };
   }
   return { builtAt: new Date().toISOString(), strict: false, entries };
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
   const rollups = shape === "unbound" || shape === "bound";
   const base = path.join(root, rollups ? "base-rollups" : "base");
   const marker = path.join(base, ".generated.json");
   let made: { sources: string[]; tables: RollupTable[] };
   if (existsSync(marker)) {
      made = JSON.parse(readFileSync(marker, "utf8")) as typeof made;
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
      made = {
         sources: gen.exportedSources,
         tables: rollups ? await addRollups(base) : [],
      };
      writeFileSync(marker, JSON.stringify(made));
   }
   const source = made.sources[0]!;
   const dirs: string[] = [];
   // The bound and unbound versions are the same files.
   const folder = rollups ? "rollups" : shape;
   for (let k = 1; k <= count; k++) {
      const dir = path.join(root, folder, `v${k}`);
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
   return {
      preset,
      shape,
      dirs,
      source,
      ...made,
      connections: rollups ? [ROLLUP_CONNECTION] : [],
   };
}

export interface M0Point {
   /** Versions asked to be loaded at this step. */
   versions: number;
   /** Versions /status reports loaded. */
   loaded: number;
   rssBytes: number;
   /** publisher_heap_used_bytes: every thread's JS heap, garbage included. */
   heapBytes?: number;
   /** The package-load workers' part of it. */
   loadWorkerHeapBytes?: number;
   /** RSS less the JS heap (publisher_memory_native_bytes): native and external. */
   externalBytes?: number;
   /** The same moment after a full collection on the main thread (heap-probe.ts); local server only. */
   retained?: HeapProbe;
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
   perVersion: {
      rss?: number;
      heap?: number;
      external?: number;
      /** Over the retained figures. */
      retainedHeap?: number;
      retainedExternal?: number;
   };
   /** With every loaded version queried on eight more of its sources. */
   queried?: Omit<M0Point, "versions" | "loadMs">;
   /** After every version but the last was deleted, the least memory an unload can leave. */
   freed?: Omit<M0Point, "versions" | "loadMs">;
   /** Why the run stopped before its last step (--m0-max-rss-mib). */
   stopped?: string;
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

/** Memory budgets the report counts versions against (bytes). */
export const BUDGETS = [512, 1024, 2048, 4096].map((m) => m * 2 ** 20);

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
