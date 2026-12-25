// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package set the main-thread regression storm publishes: two bundled
 * examples, two generated packages of fleet-like size, a materializing package
 * whose versions bind a build manifest, and a package that governs access over
 * array columns. Each is written as several versions (`<name>/<version>/`,
 * same content, `publisher.json` version bumped), because the fleet publishes
 * versions with `PUBLISHER_PACKAGE_VERSIONING=on`.
 *
 *   bun tests/perf/main-thread/fixtures.ts <out-dir> [--versions 2]
 *       [--server-version <the server's version, default this tree's>]
 *
 * Only syntax every compared build accepts belongs here: the A/B publishes the
 * same set to a baseline that may be several releases old. The one exception
 * is the materialization annotation, which no spelling serves on both ends:
 * the anchor (0.12.6) reads only `#@ persist`, and 0.28.0 refuses it. So
 * `run.ts` writes the set once per spelling, with `--server-version` (see
 * {@link materializeNote}); the sources, names and build shapes are the same
 * either way, so both sides do the same work. `run.ts` preflights
 * every package against both builds and drops one either side refuses, so a
 * new example that an old release cannot load narrows the set rather than
 * skewing it.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import {
   cpSync,
   existsSync,
   mkdirSync,
   readdirSync,
   readFileSync,
   writeFileSync,
} from "fs";
import path from "path";
import { generatePackage } from "../../../k6-tests/perf/gen-package";

const REPO_ROOT = path.resolve(import.meta.dir, "../../../../..");

export interface FixtureVersion {
   version: string;
   dir: string;
}

export interface Fixture {
   name: string;
   /** What the fixture stands for in the fleet's mix. */
   kind:
      | "example"
      | "generated"
      | "indexed"
      | "materializing"
      | "governed-arrays"
      | "extracts";
   versions: FixtureVersion[];
   /**
    * For a materializing fixture: the parquet files a manifest entry may name
    * as its physical table (DuckDB reads a quoted file path as a table).
    */
   tables?: string[];
   /** For an indexed fixture: how many `#(index)` dimensions it declares. */
   indexedDimensions?: number;
   /**
    * The package the quiet re-bind check binds: one model, no reports, no
    * index, so an identical re-bind has nothing to compile on the main
    * thread except a served copy that should not have been invalidated.
    */
   rebindProbe?: boolean;
   /**
    * The package the quiet blocking check loads (`largeIndexedLoad`, the
    * most `#(index)` dimensions), or the one the persisted-index check loads
    * (`persistedIndexLoad`, indexes over persisted sources).
    */
   indexProbe?: "blocking" | "persisted";
   /**
    * Left out when the baseline is the anchor release (anchor.json): the
    * anchor's storm was calibrated without it, and 0.12.6 takes tens of
    * seconds of main-thread time per load of it, which would push the
    * anchor's /status p90 past its calibrated range and void every nightly
    * and release verdict. Its checks run on pull requests (merge-base
    * baseline) and on dispatches that name a baseline.
    */
   notWithAnchor?: boolean;
   /**
    * Left out of the storm's placement and operation mix, and loaded only by
    * its quiet check: the extract-heavy package is loaded into an environment
    * of its own, the one that carries a DuckLake destination (storm.ts), and
    * a build whose binding holds the event loop for seconds per load would
    * otherwise swamp every storm figure rather than show in one row.
    */
   quietOnly?: boolean;
   /** For the extract-heavy fixture: how many `#(extract)` declarations it has. */
   extracts?: number;
}

export interface FixtureSet {
   dir: string;
   /** The materialization annotation the set's models are written with. */
   materializeNote: MaterializeNote;
   fixtures: Fixture[];
}

export type MaterializeNote = "#@ persist" | "#(materialize)";

/**
 * The first release that builds and serves `#(materialize) name=` with no
 * setting turned on: 0.14.0 made materialization v2 the default
 * (`PUBLISHER_MATERIALIZE`, which storm.ts's SERVER_ENV leaves at its
 * default). An older release reads only `#@ persist`.
 */
export const MATERIALIZE_SINCE = "0.14.0";

/** `a` before `b`, comparing major.minor.patch (a prerelease tag is ignored). */
function versionBefore(a: string, b: string): boolean {
   const parse = (v: string) =>
      v
         .replace(/^v/, "")
         .split(/[-+]/)[0]
         .split(".")
         .map((n) => Number(n));
   const [x, y] = [parse(a), parse(b)];
   for (let i = 0; i < 3; i++) {
      if ((x[i] ?? 0) !== (y[i] ?? 0)) return (x[i] ?? 0) < (y[i] ?? 0);
   }
   return false;
}

/**
 * The materialization annotation a server of `serverVersion` builds the
 * fixtures' rollups from: `#@ persist` before {@link MATERIALIZE_SINCE},
 * `#(materialize)` from it on (0.28.0 refuses `#@ persist`). With no version,
 * or a build of a source tree (its package.json reads `0.0.0-dev`: a release
 * stamps its version only when it publishes), this tree's own spelling.
 */
export function materializeNote(serverVersion?: string): MaterializeNote {
   if (serverVersion && !/^v?\d+\.\d+\.\d+/.test(serverVersion)) {
      throw new Error(`not a server version: ${serverVersion}`);
   }
   if (!serverVersion || /^v?0\.0\.0(-|$)/.test(serverVersion)) {
      return "#(materialize)";
   }
   return versionBefore(serverVersion, MATERIALIZE_SINCE)
      ? "#@ persist"
      : "#(materialize)";
}

// Persisted rollups over four of a generated package's fact sources, in a
// model of its own beside the generated ones. On a bind every model file of
// the package gets the new bindings, so the bind path's main-thread work
// scales with the package's model count, as it does in the fleet.
const ROLLUPS: Array<{
   name: string;
   over: string;
   keys: string;
   sql: string;
}> = [
   { name: "by_status", over: "sales_1_1", keys: "status", sql: "status" },
   { name: "by_channel", over: "sales_2_1", keys: "channel", sql: "channel" },
   {
      name: "by_status_channel",
      over: "sales_3_1",
      keys: "status, channel",
      sql: "status, channel",
   },
   {
      name: "by_quantity",
      over: "sales_4_1",
      keys: "quantity",
      sql: "quantity",
   },
];

// The re-bind probe: one model file, persisted rollups over a parquet file.
const matMiniModel = (note: MaterializeNote) => `##! experimental.persistence

source: orders is duckdb.table('data/orders.parquet') extend {
  measure:
    order_count is count()
    revenue is amount.sum()
}

${note} name="mtr_mini_by_category"
source: by_category is orders -> {
  group_by: category
  aggregate: order_count, revenue
}

${note} name="mtr_mini_by_region"
source: by_region is orders -> {
  group_by: region
  aggregate: order_count, revenue
}

source: category_report is by_category extend {
  view: top is { group_by: category; aggregate: total is revenue.sum(); limit: 5 }
}
`;

async function matMiniData(pkgDir: string): Promise<string[]> {
   const data = path.join(pkgDir, "data");
   mkdirSync(data, { recursive: true });
   const orders = path.join(data, "orders.parquet");
   await duckdb([
      `COPY (SELECT i AS id,
         (['books','games','garden','tools','toys'])[1 + i % 5] AS category,
         (['north','south','east','west'])[1 + i % 4] AS region,
         ((i * 37) % 997)::DOUBLE AS amount
       FROM range(20000) t(i)) TO ${q(orders)} (FORMAT parquet)`,
      ...["category", "region"].map(
         (
            k,
         ) => `COPY (SELECT ${k}, count(*) AS order_count, sum(amount) AS revenue
            FROM ${q(orders)} GROUP BY ALL) TO ${q(path.join(data, `by_${k}.parquet`))} (FORMAT parquet)`,
      ),
   ]);
   return ["data/by_category.parquet", "data/by_region.parquet"];
}

function matModel(note: MaterializeNote, indexReports = false): string {
   const imports = ROLLUPS.map(
      (r) =>
         `import { ${r.over} } from "model_${r.over.split("_")[1].padStart(2, "0")}.malloy"`,
   );
   const rollups = ROLLUPS.map(
      (r) => `${note} name="mtr_${r.name}"
source: ${r.name} is ${r.over} -> {
  group_by: ${r.keys}
  aggregate:
    order_count is count()
    units is quantity.sum()
}

source: ${r.name}_report is ${r.name} extend {${
         indexReports
            ? `
  dimension:
    #(index)
    ${r.keys.split(",")[0]}_ix is ${r.keys.split(",")[0]}`
            : ""
      }
  view: top is { group_by: ${r.keys.split(",")[0]}; aggregate: total is units.sum(); limit: 5 }
}`,
   );
   return `##! experimental.persistence

${imports.join("\n")}

${rollups.join("\n\n")}
`;
}

// Access governed by a given, over a table with an array column and a
// repeated record: the joins Malloy makes for them are what the array-join
// load gate walks.
const GOV_ARRAYS_MODEL = `##! experimental.givens

#(secure)
given:
  TENANTS :: string[]

#(access_filter) tenant in $TENANTS
source: events is duckdb.table('data/events.parquet') extend {
  measure:
    event_count is count()
    item_qty is items.qty.sum()
  view: by_tag is { group_by: tag is tags.each; aggregate: event_count }
  view: by_sku is { group_by: items.sku; aggregate: item_qty }
  view: by_tenant is { group_by: tenant; aggregate: event_count, item_qty }
}

#(access_filter) tenant in $TENANTS
source: tagged is events extend {
  view: tag_items is {
    group_by: tag is tags.each
    nest: skus is { group_by: items.sku; aggregate: item_qty; limit: 3 }
  }
}
`;

const GOV_ARRAYS_INDEX = `##! experimental.givens

import "events.malloy"

export { events, tagged }
`;

async function duckdb(statements: string[]): Promise<void> {
   const db = await DuckDBInstance.create(":memory:");
   const c = await db.connect();
   for (const s of statements) await c.run(s);
   c.closeSync();
}

function q(p: string): string {
   return `'${p.replace(/'/g, "''")}'`;
}

/** One parquet file per rollup, with the columns its persisted query yields. */
async function materializingTables(pkgDir: string): Promise<string[]> {
   const fact = path.join(pkgDir, "data", "fact.parquet");
   await duckdb(
      ROLLUPS.map(
         (
            r,
         ) => `COPY (SELECT ${r.sql}, count(*) AS order_count, sum(quantity) AS units
            FROM ${q(fact)} GROUP BY ALL) TO ${q(path.join(pkgDir, "data", `${r.name}.parquet`))} (FORMAT parquet)`,
      ),
   );
   return ROLLUPS.map((r) => `data/${r.name}.parquet`);
}

async function governedArraysData(dataDir: string): Promise<void> {
   mkdirSync(dataDir, { recursive: true });
   await duckdb([
      `COPY (SELECT i AS id,
         (['acme','globex','initech'])[1 + i % 3] AS tenant,
         [(['red','green','blue'])[1 + i % 3], (['big','small'])[1 + i % 2]] AS tags,
         [{'sku': 'sku-' || (i % 50)::VARCHAR, 'qty': i % 7},
          {'sku': 'sku-' || ((i + 7) % 50)::VARCHAR, 'qty': i % 3}] AS items
       FROM range(5000) t(i)) TO ${q(path.join(dataDir, "events.parquet"))} (FORMAT parquet)`,
   ]);
}

// The string dimensions every generated fact source declares, each tagged
// `#(index)` in the indexed fixture, as Credible's worker storm tags them
// (ms2data/service#7641: 0.12.1-0.12.5 compiled a fingerprint per indexed
// dimension against a model whose QueryModel was rebuilt each time).
const INDEXED = [
   "category is products.category",
   "brand is products.brand",
   "region is stores.region",
   "segment is customers.segment",
];

function tagIndexed(dir: string): number {
   let tagged = 0;
   for (const file of readdirSync(dir)) {
      if (!/^model_\d+\.malloy$/.test(file)) continue;
      const full = path.join(dir, file);
      let text = readFileSync(full, "utf8");
      for (const dim of INDEXED) {
         const parts = text.split(`    ${dim}\n`);
         tagged += parts.length - 1;
         text = parts.join(`    #(index)\n    ${dim}\n`);
      }
      writeFileSync(full, text);
   }
   return tagged;
}

// The extract-heavy fixture's shape: one source of EXTRACT_FIELDS dimensions,
// measures and views over EXTRACT_JOINS joins, and EXTRACT_TILES tile files.
// Sized so a binding that translates the shared source per extract and per
// use still blocks for seconds per load on the runner, while a storm whose
// two sides both do (main before #2709) still fits the job's time limit.
export const EXTRACT_TILES = 20;
const EXTRACT_FIELDS = 75;
const EXTRACT_JOINS = 20;
/** The origin table the spine reads, which storm.ts creates. */
export const EXTRACT_ORIGIN_TABLE = "mtr_extract_src";

function extractSpine(): string {
   const table = `pg.table('public.${EXTRACT_ORIGIN_TABLE}')`;
   const lines = [
      `source: dim is ${table} extend { primary_key: id }`,
      `source: spine is ${table} extend {`,
   ];
   for (let j = 0; j < EXTRACT_JOINS; j++) {
      lines.push(`  join_one: j${j} is dim on id = j${j}.id`);
   }
   // Every column an extract of it yields is a bigint: a string column
   // needs its origin's collation acknowledged, and Postgres's sum() is an
   // unconstrained numeric, which builds before the collation read refuse.
   for (let i = 0; i < EXTRACT_FIELDS; i++) {
      lines.push(`  dimension: d${i} is id + ${i}`);
      lines.push(`  measure: m${i} is count() { where: id > ${i} }`);
      lines.push(
         `  view: v${i} is { group_by: d${i}, j${i % EXTRACT_JOINS}.id aggregate: m${i}, top is max(id) }`,
      );
   }
   lines.push("}");
   return lines.join("\n") + "\n";
}

/** A tile file: one `#(extract)` over one of the spine's views. */
function extractTile(t: number): string {
   return [
      "##! experimental.persistence",
      'import "spine.malloy"',
      `#(extract) into="credible.tile_${t}"`,
      `source: tile_${t} is spine -> v${t % EXTRACT_FIELDS} -> { select: * }`,
      "",
   ].join("\n");
}

function setVersion(dir: string, name: string, version: string): void {
   const file = path.join(dir, "publisher.json");
   const json = existsSync(file)
      ? (JSON.parse(readFileSync(file, "utf8")) as Record<string, unknown>)
      : {};
   json.name = name;
   json.version = version;
   writeFileSync(file, JSON.stringify(json, null, 2) + "\n");
}

/** Copy `from` once per version, bumping only publisher.json's version. */
function versionsOf(
   out: string,
   name: string,
   from: string,
   count: number,
): FixtureVersion[] {
   const versions: FixtureVersion[] = [];
   for (let v = 0; v < count; v++) {
      const version = `1.0.${v}`;
      const dir = path.join(out, "packages", name, version);
      cpSync(from, dir, {
         recursive: true,
         // Nothing a load reads: eval sets, tests and lint config.
         filter: (src) =>
            !/[/\\](evals|tests|node_modules)([/\\]|$)/.test(src) &&
            !src.endsWith("eslint.config.mjs"),
      });
      setVersion(dir, name, version);
      versions.push({ version, dir });
   }
   return versions;
}

export async function buildFixtures(
   out: string,
   versions = 2,
   serverVersion?: string,
): Promise<FixtureSet> {
   const note = materializeNote(serverVersion);
   const src = path.join(out, "src");
   mkdirSync(src, { recursive: true });
   const fixtures: Fixture[] = [];

   for (const name of ["storefront", "governed-analytics"]) {
      fixtures.push({
         name,
         kind: "example",
         versions: versionsOf(
            out,
            name,
            path.join(REPO_ROOT, "examples", name),
            versions,
         ),
      });
   }

   // Fleet-sized models: the ModelDef walks and hydration this catches scale
   // with sources, fields and views, not with rows.
   for (const preset of ["medium", "large"]) {
      const name = `gen-${preset}`;
      const dir = path.join(src, name);
      await generatePackage({ dir, preset, rows: 2000, seed: 7, name });
      fixtures.push({
         name,
         kind: "generated",
         versions: versionsOf(out, name, dir, versions),
      });
   }

   const matDir = path.join(src, "mat");
   await generatePackage({
      dir: matDir,
      preset: "medium",
      rows: 2000,
      seed: 11,
      name: "mat",
   });
   writeFileSync(path.join(matDir, "mat.malloy"), matModel(note));
   const tables = await materializingTables(matDir);
   fixtures.push({
      name: "mat",
      kind: "materializing",
      versions: versionsOf(out, "mat", matDir, versions),
      tables,
   });

   const miniDir = path.join(src, "mat-mini");
   mkdirSync(miniDir, { recursive: true });
   writeFileSync(path.join(miniDir, "mat.malloy"), matMiniModel(note));
   writeFileSync(
      path.join(miniDir, "publisher.json"),
      JSON.stringify({ name: "mat-mini", version: "1.0.0" }),
   );
   fixtures.push({
      name: "mat-mini",
      kind: "materializing",
      tables: await matMiniData(miniDir),
      versions: versionsOf(out, "mat-mini", miniDir, versions),
      rebindProbe: true,
   });

   // A moderately large model with tens of indexed dimensions: 30 fact
   // sources over 6 files, four indexed string dimensions each, all
   // re-exported by index.malloy.
   const indexDir = path.join(src, "gen-index");
   await generatePackage({
      dir: indexDir,
      preset: "indexed",
      shape: {
         models: 6,
         sourcesPerModel: 5,
         dimensions: 12,
         measures: 10,
         views: 4,
      },
      rows: 2000,
      seed: 13,
      name: "gen-index",
   });
   const indexedDimensions = tagIndexed(indexDir);
   fixtures.push({
      name: "gen-index",
      kind: "indexed",
      versions: versionsOf(out, "gen-index", indexDir, versions),
      indexedDimensions,
   });

   // A fleet-sized indexed package, as Credible's storm generates them: the
   // large preset, four indexed string dimensions on each of its 144 fact
   // sources (576), nothing persisted. 0.18.11 walked each indexed source's
   // struct on the main thread after every load (#2190), hundreds of ms in
   // one block per load of this package.
   const indexLargeDir = path.join(src, "gen-index-large");
   await generatePackage({
      dir: indexLargeDir,
      preset: "large",
      rows: 2000,
      seed: 17,
      name: "gen-index-large",
   });
   // Tagged before the versions are copied from it.
   const indexLargeDimensions = tagIndexed(indexLargeDir);
   fixtures.push({
      name: "gen-index-large",
      kind: "indexed",
      versions: versionsOf(out, "gen-index-large", indexLargeDir, versions),
      indexedDimensions: indexLargeDimensions,
      indexProbe: "blocking",
      notWithAnchor: true,
   });

   // Indexed dimensions over persisted sources: the `mat` package with its
   // fact sources' four string dimensions indexed and one indexed dimension
   // on each persisted rollup's report source, so an index reaches a stored
   // table and its build ID is computed on every load.
   const matIndexDir = path.join(src, "mat-index");
   await generatePackage({
      dir: matIndexDir,
      preset: "medium",
      rows: 2000,
      seed: 19,
      name: "mat-index",
   });
   writeFileSync(path.join(matIndexDir, "mat.malloy"), matModel(note, true));
   const matIndexTables = await materializingTables(matIndexDir);
   const matIndexDimensions = tagIndexed(matIndexDir) + ROLLUPS.length;
   fixtures.push({
      name: "mat-index",
      kind: "materializing",
      versions: versionsOf(out, "mat-index", matIndexDir, versions),
      tables: matIndexTables,
      indexedDimensions: matIndexDimensions,
      indexProbe: "persisted",
      notWithAnchor: true,
   });

   // An extract-heavy package: one large source, read from the Postgres
   // origin the storm creates for it (storm.ts, MTR_POSTGRES_URL), and many
   // tile files that import it, one `#(extract)` each, as a package of
   // dashboards over one model declares them. Binding them runs on the main
   // thread during a load (the extract scan, re-root and plan): a binding
   // that translates the shared source again for every extract and every use
   // held the event loop for tens of seconds per load of a package like this.
   const extractDir = path.join(src, "gen-extract");
   mkdirSync(extractDir, { recursive: true });
   writeFileSync(path.join(extractDir, "spine.malloy"), extractSpine());
   for (let t = 0; t < EXTRACT_TILES; t++) {
      writeFileSync(path.join(extractDir, `tile_${t}.malloy`), extractTile(t));
   }
   writeFileSync(
      path.join(extractDir, "publisher.json"),
      JSON.stringify({ name: "gen-extract", version: "1.0.0" }),
   );
   fixtures.push({
      name: "gen-extract",
      kind: "extracts",
      versions: versionsOf(out, "gen-extract", extractDir, versions),
      extracts: EXTRACT_TILES,
      quietOnly: true,
      notWithAnchor: true,
   });

   const govDir = path.join(src, "gov-arrays");
   mkdirSync(govDir, { recursive: true });
   writeFileSync(path.join(govDir, "events.malloy"), GOV_ARRAYS_MODEL);
   writeFileSync(path.join(govDir, "index.malloy"), GOV_ARRAYS_INDEX);
   writeFileSync(
      path.join(govDir, "publisher.json"),
      JSON.stringify({ name: "gov-arrays", version: "1.0.0" }),
   );
   await governedArraysData(path.join(govDir, "data"));
   fixtures.push({
      name: "gov-arrays",
      kind: "governed-arrays",
      versions: versionsOf(out, "gov-arrays", govDir, versions),
   });

   const set: FixtureSet = { dir: out, materializeNote: note, fixtures };
   writeFileSync(path.join(out, "fixtures.json"), JSON.stringify(set, null, 2));
   return set;
}

if (import.meta.main) {
   const args = process.argv.slice(2);
   const out = args.find((a) => !a.startsWith("--"));
   const i = args.indexOf("--versions");
   const v = args.indexOf("--server-version");
   if (!out) {
      console.error(
         "usage: bun fixtures.ts <out-dir> [--versions 2] [--server-version 0.12.6]",
      );
      process.exit(2);
   }
   const set = await buildFixtures(
      path.resolve(out),
      i >= 0 ? Number(args[i + 1]) : 2,
      v >= 0 ? args[v + 1] : undefined,
   );
   console.log(
      set.fixtures
         .map((f) => `${f.name} (${f.kind}) x${f.versions.length}`)
         .join("\n"),
   );
}
