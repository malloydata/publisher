// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The plan a run is given from the version's file and the build models that the
 * load worker makes is the plan that it compiles itself (`compileRunPlan`): the same
 * tables, addresses, build SQL and key checks, with no text compiled on this thread.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   type BuildManifest,
   Malloy,
   type PersistSource,
} from "@malloydata/malloy";
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { contractFor } from "../../../test_helpers/contract_fixture";
import {
   BESIDE_EVERY_KIND,
   EVERY_KIND,
   type StoredDialect,
   WAREHOUSES,
} from "../../../test_helpers/dialect_connection";
import { managedLake } from "../../../test_helpers/managed_lake";
import {
   closeCorpus,
   HAMMER_URL,
   hammerModels,
   materializes,
} from "../../../test_helpers/persist_corpus";
import {
   allStored,
   modelsIn,
   type OpenedVersion,
   publishedVersions,
   settingsOf,
} from "../../../test_helpers/published_versions";
import {
   lacksItsData,
   REPOSITORY,
   REPOSITORY_PACKAGES,
} from "../../../test_helpers/repository_packages";
import { withOneDrawnName } from "../../../test_helpers/steady_names";
import { recordConnectionType } from "../../connections/connection_type";
import { SAVED_TARGETS, savedTargetPath } from "../../core/saved_target";
import { sourceDefOf } from "../../model/ir/compiled_model";
import type {
   OverStoredBase,
   RollupVariantPlan,
   TablePlan,
} from "../domain/table_plans";
import type { PackagePlan } from "../domain/package_plan";
import {
   addressSQL,
   buildSQLOf,
   compiledSourceIDOf,
   compilerBuildId,
   forceUnkeyableForTests,
   isUnkeyable,
   withheldKeysOf,
} from "../plan/addressing";
import { fileForCompiler } from "../domain/build_resolution";
import { compileRunPlan, type RunPlan, runPlanOf } from "./run_plan";

const { open, publishedOf, versionFileOf, cleanup } = publishedVersions();
/** The spy of the test that runs; a test that fails or times out does not restore it. */
let spied: { mockRestore(): void } | undefined;
/** One of each test: what a test that timed out still does, it does in a later one's time. */
let running = {};
afterEach(async () => {
   running = {};
   spied?.mockRestore();
   spied = undefined;
   await cleanup();
});

type Ports = Partial<ReturnType<typeof publishedOf>>;

/** A manifest that holds every table of `tables`, as the compiler looks them up. */
function allBuilt(tables: RunPlan["tables"]): BuildManifest {
   const entries: BuildManifest["entries"] = {};
   for (const [sourceID, { source, target }] of Object.entries(tables)) {
      if (isUnkeyable(source)) continue;
      const tableName = `built_${sourceID.split("@")[0]}`;
      entries[compilerBuildId(source, target)] ??= { tableName };
   }
   return { entries, strict: false };
}

/** All that a build reads of a source, as plain data. */
function sourceAsBuilt(source: PersistSource, built: BuildManifest) {
   const { name, sourceID, connectionName, dialectName } = source;
   return {
      name,
      sourceID,
      connectionName,
      dialectName,
      compiledID: compiledSourceIDOf(source),
      def: sourceDefOf(source),
      ...(isUnkeyable(source)
         ? { unkeyable: true }
         : {
              key: compilerBuildId(source),
              addressSQL: addressSQL(source),
              sql: buildSQLOf(source, { entries: {} }),
              sqlOverTables: buildSQLOf(source, built),
           }),
   };
}

function overStored(over: OverStoredBase, built: BuildManifest) {
   const { source, baseBuildSource, plannedBaseSource, alsoOver, ...data } =
      over;
   const as = (one: PersistSource | undefined) =>
      one && sourceAsBuilt(one, built);
   return {
      ...data,
      source: as(source),
      baseBuildSource: as(baseBuildSource),
      plannedBaseSource: as(plannedBaseSource),
      alsoOver: alsoOver?.map((one) => ({
         rerootedSourceID: one.rerootedSourceID,
         baseBuildSource: as(one.baseBuildSource),
         plannedSource: as(one.plannedSource),
      })),
   };
}

function tableAsBuilt(table: TablePlan, built: BuildManifest) {
   // Its `definition` is what the plan compares, which no build reads.
   const {
      source,
      target,
      columnOrigins,
      overStoredBase,
      definition: _definition,
      ...data
   } = table as TablePlan & { overStoredBase?: OverStoredBase };
   return {
      ...data,
      source: sourceAsBuilt(source, built),
      target: target && [target.buildId, target.sql],
      columnOrigins: columnOrigins && [...columnOrigins],
      overStoredBase: overStoredBase && overStored(overStoredBase, built),
   };
}

/** All that a run reads of its plan, as plain data. */
async function asBuilt({
   tables,
   connections,
   keyCheckCompilers = new Map(),
   addressReads,
   ...data
}: RunPlan) {
   const built = allBuilt(tables);
   const checks: Record<string, string[]> = {};
   for (const [key, compile] of keyCheckCompilers) {
      // One of a table that the plan refuses is never asked for.
      if (!(key.split("\u0000")[0]! in tables)) continue;
      checks[key] = [
         await compile({ entries: {} }, data.connectionDigests),
         await compile(built, data.connectionDigests),
      ];
   }
   return {
      ...data,
      connections: [...connections].sort(([a], [b]) => (a < b ? -1 : 1)),
      order: Object.keys(tables),
      tables: Object.fromEntries(
         Object.entries(tables).map(([id, table]) => [
            id,
            tableAsBuilt(table, built),
         ]),
      ),
      addressReads,
      checks,
   };
}

/**
 * The file says of a plan that leaves out nothing that its lists are empty. A table with
 * no address of its own is left out of the file's plan where it is bound, which refuses
 * or omits it there: `unplanned` does not name its file, and no run reads that.
 */
const withLists = ({ plan, unplanned: _, ...data }: PackagePlan) => ({
   ...data,
   plan: plan && { omittedSources: [], omittedFiles: [], ...plan },
});

/** Whether a string or a key in `value` contains `text`; each object is read once. */
function holdsText(
   value: unknown,
   text: string,
   seen = new Set<unknown>(),
): boolean {
   if (typeof value === "string") return value.includes(text);
   if (typeof value !== "object" || value === null || seen.has(value)) {
      return false;
   }
   seen.add(value);
   const parts =
      value instanceof Map || value instanceof Set
         ? [...value].flat()
         : Object.entries(value).flat();
   return parts.some((part) => holdsText(part, text, seen));
}

/** The plan made of the file, with no compile, and the one compiled here. */
async function bothPlans(opened: OpenedVersion, ports: Ports = {}) {
   const test = running;
   const { tables: stored, buildModels, saves } = await versionFileOf(opened);
   const failed = new Set(
      saves.made.flatMap(({ path, state }) => (state === "failed" ? path : [])),
   );
   const pkg = {
      ...publishedOf(opened),
      refusedModelPaths: () => failed,
      ...ports,
   };
   const built = await buildModels();
   if (test !== running) throw new Error("its test has ended");
   const compiles = (spied = spyOn(Malloy, "compile"));
   const made = await runPlanOf(pkg, {
      stored,
      settings: settingsOf(opened),
      built,
   });
   const asMade = await asBuilt(made.runPlan);
   expect(compiles).not.toHaveBeenCalled();
   const compiled = await compileRunPlan(pkg);
   if (asMade.order.length > 0) expect(compiles).toHaveBeenCalled();
   if (test === running) compiles.mockRestore();
   const asCompiled = await asBuilt(compiled.runPlan);
   if (Object.keys(stored.tables).length === 0) {
      // Only a table's refusal reads them, so the file of none has none.
      asCompiled.accessReads = [];
      compiled.packagePlan.accessReads = [];
   }
   // No database has a table of the name that a save gives an extract's target. Only a
   // key check has it, which the connection bound to the extracts reads.
   const unchecked = Object.values(asMade.tables).map(
      ({ rollup, ...table }) => ({
         ...table,
         ...(rollup && { rollup: { ...rollup, parentKeyChecks: undefined } }),
      }),
   );
   expect(holdsText(unchecked, SAVED_TARGETS)).toBe(false);
   return { made, asMade, compiled, asCompiled };
}

/** Hold the plan made of the file to the one compiled here, and answer it. */
async function proven(...of: Parameters<typeof bothPlans>) {
   const { made, asMade, compiled, asCompiled } = await bothPlans(...of);
   expect(withOneDrawnName(asMade)).toEqual(withOneDrawnName(asCompiled));
   expect(withLists(made.packagePlan)).toEqual(withLists(compiled.packagePlan));
   return { made, asMade };
}

describe("the plan of a run is the one it compiles itself", () => {
   for (const dir of REPOSITORY_PACKAGES.filter((d) => !lacksItsData(d))) {
      it(`${path.relative(REPOSITORY, dir)}`, async () => {
         await proven(await open(modelsIn(dir), { from: dir }));
      }, 120_000);
   }
   for (const example of [
      "storefront",
      "governed-analytics",
      "clinical-records",
      "html-data-app",
   ]) {
      it(`examples/${example}, everything stored`, async () => {
         const dir = path.join(REPOSITORY, "examples", example);
         const { asMade } = await proven(
            await open(modelsIn(dir, allStored), { from: dir }),
         );
         expect(asMade.order.length).toBeGreaterThan(0);
      }, 300_000);
   }
   for (const dialect of Object.keys(WAREHOUSES) as StoredDialect[]) {
      it(`every kind of table, on ${dialect}`, async () => {
         const { asMade } = await proven(
            await open(
               { "beside.malloy": BESIDE_EVERY_KIND, "m.malloy": EVERY_KIND },
               { dialect },
            ),
         );
         expect(asMade.order.length).toBeGreaterThanOrEqual(6);
      }, 120_000);
   }
});

/** The parts of a plan that a build reads in a way of its own, each counted. */
function counted(
   asMade: Awaited<ReturnType<typeof asBuilt>>,
): Record<string, number> {
   const tables = Object.values(asMade.tables);
   const count = (has: (table: (typeof tables)[number]) => unknown) =>
      tables.filter((table) => has(table)).length;
   return {
      ...Object.fromEntries(
         ["materialize", "pair", "rollup", "view"].map((kind) => [
            kind,
            count((t) => t.kind === kind),
         ]),
      ),
      overStored: count((t) => t.overStoredBase),
      overSeveral: count((t) => t.overStoredBase?.alsoOver),
      overOtherFile: count((t) => t.overStoredBase?.plannedBaseSource),
      overPair: count((t) => t.overStoredBase?.pairLeafKeys),
      ownKey: count((t) => (t.rollup as RollupVariantPlan)?.keyCheck),
      parentKeys: count(
         (t) => (t.rollup as RollupVariantPlan)?.parentKeyChecks,
      ),
      grainKeys: count(
         (t) => (t.rollup as RollupVariantPlan)?.grainJoinKeyChecks,
      ),
      columnOrigins: count((t) => t.columnOrigins),
      checks: Object.keys(asMade.checks).length,
   };
}

const SEEDS = [
   "CREATE TABLE crew_t AS SELECT 1 AS flight_id, 3 AS size",
   "CREATE TABLE flights_t AS SELECT 1 AS id, 'AA' AS carrier",
   "CREATE TABLE accounts_t AS SELECT 1 AS account_id, 'EU' AS region",
   "CREATE TABLE subs_t AS SELECT 10 AS sub_id, 1 AS account_id, DATE '2026-01-01' AS period, 1.5::DOUBLE AS amount",
   "CREATE TABLE raw_t AS SELECT 'a' AS cat, 'x' AS region, 1.5::DOUBLE AS amt",
   "CREATE TABLE picks_t AS SELECT 1 AS pick_id, 'a' AS cat",
];

const crewJoinedBy = (join: string) => `
source: crew is duckdb.table('crew_t') extend {
  primary_key: flight_id
  #(rollup) grain=["flight_id"]
  measure: crew_size is size.sum()
}
source: flights is duckdb.table('flights_t') extend {
  primary_key: id
  ${join}
  measure: flight_count is count()
}
`;

const PAIR = `
source: picks is duckdb.table('picks_t') extend { primary_key: pick_id }
#(materialize) inline=["p"]
source: paired is duckdb.table('raw_t') extend {
  primary_key: cat
  join_many: p is picks on p.cat = cat
  measure: total is amt.sum()
}
`;

/** Packages of what a build reads in a way of its own, and how many tables show it. */
const CASES: Record<string, [Record<string, string>, Record<string, number>]> =
   {
      "a rollup checked at its own key": [
         { "m.malloy": crewJoinedBy("join_one: crew with id") },
         { rollup: 1, ownKey: 1 },
      ],
      "a rollup that no join reads by its key": [
         { "m.malloy": crewJoinedBy("") },
         { rollup: 1, ownKey: 0 },
      ],
      "a rollup checked at the key of a source that reads it": [
         { "m.malloy": crewJoinedBy("join_many: crew on crew.flight_id = id") },
         { rollup: 1, parentKeys: 1 },
      ],
      "a rollup checked in another file than its own": [
         {
            "crew.malloy": crewJoinedBy(""),
            "reads.malloy": `import "crew.malloy"
source: more is duckdb.table('flights_t') extend {
  primary_key: id
  join_one: crew with id
}
`,
         },
         { rollup: 1, ownKey: 1 },
      ],
      "a rollup checked at a join that its grain reads": [
         {
            "m.malloy": `
source: accounts is duckdb.table('accounts_t') extend { primary_key: account_id }
source: subs is duckdb.table('subs_t') extend {
  primary_key: sub_id
  join_one: account is accounts with account_id
  #(rollup) grain=["account.region"]
  measure: mrr is amount.sum()
}
`,
         },
         { rollup: 1, grainKeys: 1 },
      ],
      "a source that inlines a join_one": [
         {
            "m.malloy": `
source: accounts is duckdb.table('accounts_t') extend { primary_key: account_id }
#(materialize) inline=["account"]
source: subs is duckdb.table('subs_t') extend {
  primary_key: sub_id
  join_one: account is accounts with account_id
}
`,
         },
         { materialize: 1, checks: 1 },
      ],
      "a view and a query over a table that inlines a join_many": [
         {
            "m.malloy": `${PAIR}
source: viewed is paired extend {
  #(materialize)
  view: by_cat is { group_by: cat; aggregate: total, n is p.count() }
}
#(materialize)
query: asked is paired -> { group_by: cat; aggregate: total }
`,
         },
         { pair: 1, view: 2, overPair: 2 },
      ],
      "a view, a query, a rollup and a source over several tables": [
         {
            "m.malloy": `
source: raw is duckdb.table('raw_t')
#(materialize) name="s.a"
source: a is raw -> { select: cat, amt }
#(materialize) name="s.b"
source: b is raw -> { select: cat, amt }
source: j is a extend {
  join_one: b on b.cat = cat
  #(materialize)
  view: by_cat is { group_by: cat; aggregate: t is amt.sum(), t2 is b.amt.sum() }
}
#(materialize)
query: q is j -> { group_by: cat; aggregate: t2 is b.amt.sum() }
source: r is a extend {
  join_one: b on b.cat = cat
  #(rollup) grain=["cat"]
  measure: t2 is b.amt.sum()
}
#(materialize)
source: jm is a extend { join_one: b on b.cat = cat }
`,
         },
         { materialize: 3, rollup: 1, view: 2, overSeveral: 3 },
      ],
      "views and a rollup over a table of another file": [
         {
            "base.malloy": `
#(materialize)
source: a is duckdb.table('raw_t') extend { dimension: again is cat }
`,
            "over.malloy": `import "base.malloy"
source: s is a extend {
  #(materialize)
  view: by_cat is { group_by: again; aggregate: n is count() }
  #(rollup) grain=["cat"]
  measure: total is amt.sum()
}
#(materialize)
source: more is a extend { dimension: twice is amt * 2 }
`,
         },
         { materialize: 2, rollup: 1, view: 1 },
      ],
      "tables beside a file that does not compile": [
         {
            "bad.malloy": "source: bad is nothing_there\n",
            "good.malloy": `
#(materialize)
source: a is duckdb.table('raw_t') -> { group_by: cat }
`,
         },
         { materialize: 1 },
      ],
   };

describe("what a build reads in a way of its own", () => {
   for (const [what, [models, expected]] of Object.entries(CASES)) {
      it(
         what,
         async () => {
            const opened = await open(models);
            for (const sql of SEEDS) await opened.duckdb.runSQL(sql);
            const { asMade } = await proven(opened);
            expect(counted(asMade)).toMatchObject(expected);
         },
         60_000,
      );
   }

   it("a table over a pair table whose key check failed is refused, unless the pair is built again", async () => {
      const opened = await open({
         "m.malloy": `${PAIR}
#(materialize)
source: more is paired extend { dimension: again is cat }
`,
      });
      for (const sql of SEEDS) await opened.duckdb.runSQL(sql);
      const { asMade } = await proven(opened, {
         boundTableContract: () => contractFor() as never,
      });
      const more = Object.values(asMade.tables).find(
         ({ source }) => source.name === "more",
      );
      expect(more).toMatchObject({ unusableUnlessParentRebuilt: true });
   }, 60_000);

   it("SQL that its author wrote on a connection that is managed now", async () => {
      const opened = await open(
         { "m.malloy": EVERY_KIND },
         { dialect: "postgres" },
      );
      const wh = opened.connections.get("wh")!;
      recordConnectionType(wh, "postgres", { managed: true });
      const { made } = await proven(opened);
      expect(
         Object.values(made.packagePlan.plan!.refusedSources!).map(
            ({ reason }) => reason,
         ),
      ).toContain("managed_author_sql");
   }, 60_000);

   it("two connections that Malloy gives one digest, with one SQL text on both", async () => {
      const opened = await open(
         {
            "m.malloy": `#(materialize)
source: one is duckdb.sql("SELECT 1 AS id") -> { group_by: id }
#(materialize)
source: two is wh.sql("SELECT 1 AS id") -> { group_by: id }
#(materialize)
source: three is one -> { group_by: id }
#(materialize)
source: alone is wh.sql("SELECT 7 AS id") -> { group_by: id }
`,
         },
         { dialect: "duckdb" },
      );
      const digest = opened.duckdb.getDigest();
      opened.connections.get("wh")!.getDigest = () => digest;
      const { asMade } = await proven(opened);
      const { tables, addresses } = asMade;
      const idOf = (name: string) =>
         Object.keys(tables).find((id) => id.startsWith(`${name}@`))!;
      const keyOf = (name: string) =>
         (tables[idOf(name)]!.source as { key?: string }).key;
      const key = keyOf("one")!;
      expect(keyOf("two")).toBe(key);
      // A manifest entry at Malloy's own key would be read for both.
      const entry = { tableName: "built_of_one" };
      const filed = fileForCompiler(
         { entries: { [key]: entry }, strict: false },
         {
            addressBySourceId: {},
            compilerKeyBySourceId: {},
            withheldKeys: withheldKeysOf(addresses),
         },
      );
      expect(filed.entries).toEqual({});
      for (const name of ["one", "two", "three"]) {
         expect(addresses![idOf(name)]).toMatchObject({
            withheld: expect.any(Array),
         });
      }
      expect(typeof addresses![idOf("alone")]).toBe("string");
   }, 60_000);

   it("a stored source and a view that read a given with no default", async () => {
      const opened = await open({
         "m.malloy": `##! experimental.givens
given: REGION :: string
source: raw is duckdb.table('raw_t') extend {
  #(materialize)
  view: by_cat is { group_by: cat; where: region = $REGION }
}
#(materialize)
source: of_region is raw -> { group_by: cat; where: region = $REGION }
#(materialize)
source: of_all is raw -> { group_by: cat }
`,
      });
      for (const sql of SEEDS) await opened.duckdb.runSQL(sql);
      // Neither plan has an address of them: no value is there to write their SQL with.
      const { made, asMade } = await proven(opened);
      const refused = Object.values(made.packagePlan.plan!.refusedSources!);
      expect(refused.map(({ reason }) => reason)).toEqual([
         "reads_given",
         "reads_given",
      ]);
      for (const { sourceID } of refused) {
         expect(asMade.addresses![sourceID]).toMatchObject({
            unaddressable: expect.stringContaining("reads given 'REGION'"),
         });
      }
   }, 60_000);

   it("a package with an extract, and a stored source over its copy", async () => {
      const folder = fs.mkdtempSync(path.join(os.tmpdir(), "run-plan-lake-"));
      const lake = await managedLake(folder);
      const pg = recordConnectionType(
         new DuckDBConnection("pg", path.join(folder, "pg.duckdb")),
         "duckdb",
      );
      try {
         await pg.runSQL(
            "CREATE TABLE src AS SELECT 1 AS id, 2.5::DOUBLE AS amount",
         );
         const opened = await open(
            {
               "copy.malloy": `#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is pg.table('main.src') -> { select: id, amount }
`,
               "reader.malloy": `source: orders is credible.table('orders')
#(materialize)
source: over_copy is orders -> { group_by: id }
#(materialize)
source: beside is pg.table('main.src') -> { group_by: id }
`,
            },
            {
               on: new Map([
                  ["credible", lake.managed],
                  ["pg", pg],
               ]),
               lake: lake.extracts,
            },
         );
         const { made, asMade, compiled, asCompiled } = await bothPlans(opened);
         // The file names the copy as declared where it says why the refused table
         // has no address, and a run that compiles names it by its address.
         expect(withOneDrawnName(asMade.tables)).toEqual(
            withOneDrawnName(asCompiled.tables),
         );
         expect(withLists(made.packagePlan).plan).toEqual(
            withLists(compiled.packagePlan).plan,
         );
         expect(asMade.order.map((id) => id.split("@")[0])).toEqual(["beside"]);
         expect(
            Object.values(made.packagePlan.plan!.refusedSources!).map(
               ({ reason }) => reason,
            ),
         ).toEqual(["extract_reader_stored"]);
      } finally {
         await pg.close();
         await lake.close();
         fs.rmSync(folder, { recursive: true, force: true });
      }
   }, 60_000);

   it("a rollup checked at the key of a source over an extract's copy, which reads the copy", async () => {
      const folder = fs.mkdtempSync(path.join(os.tmpdir(), "run-plan-lake-"));
      const lake = await managedLake(folder);
      const pg = recordConnectionType(
         new DuckDBConnection("pg", path.join(folder, "pg.duckdb")),
         "duckdb",
      );
      try {
         await pg.runSQL(
            "CREATE TABLE src AS SELECT 1 AS id, 2.5::DOUBLE AS amount",
         );
         const crew =
            "CREATE TABLE credible.main.crew_t AS SELECT 1 AS flight_id, 3 AS size";
         // Its column types are read here, with no lake behind it.
         await lake.managed.runSQL("ATTACH ':memory:' AS credible");
         await lake.managed.runSQL(crew);
         const destination = (await lake.extracts
            .destinationConfig()
            .connections.lookupConnection("lake")) as DuckDBConnection;
         await destination.runSQL(crew);
         const opened = await open(
            {
               "copy.malloy": `#(extract) into="credible.orders" freshness.window="1h"
query: orders_extract is pg.table('main.src') -> { select: id, amount }
`,
               "reader.malloy": `source: crew is credible.table('main.crew_t') extend {
  primary_key: flight_id
  #(rollup) grain=["flight_id"]
  measure: crew_size is size.sum()
}
source: orders is credible.table('orders') extend {
  primary_key: id
  join_many: crew on crew.flight_id = id
}
`,
            },
            {
               on: new Map([
                  ["credible", lake.managed],
                  ["pg", pg],
               ]),
               lake: lake.extracts,
            },
         );
         const { asMade, asCompiled } = await bothPlans(opened);
         const checkOf = ({ tables }: typeof asMade) =>
            Object.values(tables).flatMap(
               ({ rollup }) =>
                  (rollup as RollupVariantPlan)?.parentKeyChecks ?? [],
            )[0]!.sql;
         // The file has the name that a save gives the copy, and a run that
         // compiles its address. The connection reads the one copy by either.
         const [ofFile, ofCompile] = [checkOf(asMade), checkOf(asCompiled)];
         expect(ofFile).toContain(savedTargetPath("orders"));
         const address = /extracts\.(orders__x\w+)/.exec(ofCompile)![1]!;
         const tag = { publisherExtract: { address, generation: 1 } };
         for (const sql of [
            "BEGIN TRANSACTION",
            `CALL credible.set_commit_message('malloy-publisher', 'extract', extra_info => '${JSON.stringify(tag)}')`,
            `CREATE TABLE credible.extracts.${address}__g1 AS SELECT unnest([1, 1, 2]) AS id, 2.5::DOUBLE AS amount`,
            "COMMIT",
         ]) {
            await destination.runSQL(sql);
         }
         const { rows } = await destination.runSQL(
            "SELECT max(snapshot_id)::INTEGER AS at FROM credible.snapshots()",
         );
         const { binder, bound } = opened.extracts!;
         binder.setManifestEntries(() => [
            {
               physicalTableName: `${address}__g1`,
               destination: "credible",
               dataAsOf: new Date().toISOString(),
               generation: 1,
               extract: {
                  target: "credible.orders",
                  address,
                  snapshot: Number(rows[0]!.at),
               },
            },
         ]);
         const reads = await bound.lookupConnection("credible");
         const found = await reads.runSQL(ofFile);
         expect(found.rows).toEqual((await reads.runSQL(ofCompile)).rows);
         expect(found.rows).not.toEqual([]);
      } finally {
         await pg.close();
         await lake.close();
         fs.rmSync(folder, { recursive: true, force: true });
      }
   }, 60_000);
});

describe("where the parts do not fit", () => {
   const STORED = {
      "m.malloy": `#(materialize)
source: a is duckdb.sql("SELECT 1 AS id") -> { group_by: id }
`,
   };

   const partsOf = async (
      models: Record<string, string>,
      {
         dialect,
         beside,
      }: { dialect?: StoredDialect; beside?: DuckDBConnection } = {},
   ) => {
      const opened = await open(models, { dialect });
      if (beside) opened.connections.set(beside.name, beside);
      const { tables, saves, buildModels } = await versionFileOf(opened);
      return {
         opened,
         stored: tables,
         settings: settingsOf(opened),
         saves,
         buildModels,
         built: await buildModels(),
      };
   };
   const planned = (
      {
         opened,
         buildModels: _,
         saves: __,
         ...inputs
      }: Awaited<ReturnType<typeof partsOf>>,
      ports: Ports = {},
      signal?: AbortSignal,
   ) => runPlanOf({ ...publishedOf(opened), ...ports }, inputs, signal);

   it("fails a run whose build models lack a planned table", async () => {
      const parts = await partsOf(STORED);
      const built = { ...parts.built, tables: {} };
      await expect(planned({ ...parts, built })).rejects.toThrow(
         "changed while its run was planned: a is not",
      );
   }, 60_000);

   it("fails a run whose build models are of another text than the facts", async () => {
      const over = (more: string) =>
         partsOf({
            "m.malloy": `#(materialize)
source: a is duckdb.sql("SELECT 1 AS id") extend { where: id > ${more} }
`,
         });
      const [one, two] = [await over("1"), await over("2")];
      // The same sourceID and shape: only the text tells them apart.
      expect(Object.keys(two.built.tables)).toEqual(
         Object.keys(one.built.tables),
      );
      await expect(planned({ ...one, built: two.built })).rejects.toMatchObject(
         { name: "RunNotPlannedError", isForNow: true },
      );
   }, 60_000);

   it("fails a run whose build models are over other types than the facts", async () => {
      const parts = await partsOf(
         {
            "m.malloy": `#(materialize)
source: a is wh.table('orders') -> { select: * }
`,
         },
         { dialect: "postgres" },
      );
      const inputs = parts.saves.inputs.map((input) =>
         input.kind === "table" && input.types && "columns" in input.types
            ? {
                 ...input,
                 types: {
                    ...input.types,
                    columns: input.types.columns.map((column) => ({
                       ...column,
                       nativeType: "text",
                    })),
                 },
              }
            : input,
      );
      const built = await parts.buildModels({ inputs });
      await expect(planned({ ...parts, built })).rejects.toThrow(
         "changed while its run was planned: a is not",
      );
   }, 60_000);

   for (const what of ["added", "removed"]) {
      it(`plans a run after a connection that nothing reads was ${what}`, async () => {
         const beside = new DuckDBConnection("unrelated", ":memory:");
         try {
            const parts = await partsOf(
               STORED,
               what === "removed" ? { beside } : {},
            );
            const connections = [{ name: "duckdb", dialect: "duckdb" }];
            if (what === "added") {
               connections.push({ name: "unrelated", dialect: "duckdb" });
            }
            const built = await parts.buildModels({ connections });
            const { runPlan } = await planned({ ...parts, built });
            expect(Object.keys(runPlan.tables)).toHaveLength(1);
         } finally {
            await beside.close();
         }
      }, 60_000);
   }

   it("gives no address to a source that Malloy cannot key here, and plans the others", async () => {
      const parts = await partsOf({
         "m.malloy": `${STORED["m.malloy"]}#(materialize)
source: forced is duckdb.sql("SELECT 2 AS id") -> { group_by: id }
`,
      });
      const { opened } = parts;
      forceUnkeyableForTests((source) =>
         source.name === "forced__mat"
            ? "Parameter x has no value."
            : undefined,
      );
      try {
         const made = await planned(parts);
         const compiled = await compileRunPlan(publishedOf(opened));
         const { addresses } = made.runPlan;
         expect(addresses).toEqual(compiled.runPlan.addresses);
         expect(Object.values(addresses!)).toContainEqual({
            unaddressable: expect.stringContaining("Parameter x has no value."),
         });
      } finally {
         forceUnkeyableForTests(undefined);
      }
   }, 60_000);

   it("fails a run whose build is over a stored table in the plan and not in the models", async () => {
      const parts = await partsOf({
         "m.malloy": `source: raw is duckdb.sql("SELECT 1 AS id")
#(materialize)
source: base is raw -> { group_by: id }
source: over is base extend {
  #(materialize)
  view: by_id is { group_by: id }
}
`,
      });
      const [id, over] = Object.entries(parts.built.tables).find(
         ([, { overStored }]) => overStored,
      )!;
      const { overStored: _, ...alone } = over;
      const tables = { ...parts.built.tables, [id]: alone };
      await expect(
         planned({ ...parts, built: { ...parts.built, tables } }),
      ).rejects.toThrow(`The build of ${id} is not the planned one.`);
   }, 60_000);

   it("stops between two models once the run is cancelled", async () => {
      const parts = await partsOf({
         ...STORED,
         "n.malloy": STORED["m.malloy"].replace("source: a", "source: b"),
      });
      const cancelled = new AbortController();
      const { models } = parts.built;
      expect(models).toHaveLength(2);
      let opened = 0;
      const built = {
         ...parts.built,
         models: new Proxy(models, {
            get(from, at, receiver) {
               if (at === "0" || at === "1") {
                  opened++;
                  cancelled.abort();
               }
               return Reflect.get(from, at, receiver);
            },
         }),
      };
      await expect(
         planned({ ...parts, built }, {}, cancelled.signal),
      ).rejects.toMatchObject({ name: "BuildCancelledError" });
      expect(opened).toBe(1);
   }, 60_000);
});

const typed = (connections: ReadonlyMap<string, DuckDBConnection>) =>
   new Map(
      [...connections].map(([name, one]) => [
         name,
         recordConnectionType(one, "duckdb"),
      ]),
   );

it("so it is for each package of the hammer's scenarios", async () => {
   const { models } = await hammerModels(materializes);
   const total: Record<string, number> = {};
   const seen = new Set<unknown>();
   const wrong: string[] = [];
   try {
      for (const { label, files, entry, connections } of models) {
         const folder = entry.slice(
            0,
            entry.indexOf("/", HAMMER_URL.length) + 1,
         );
         // Its table is not where the stand-in puts it, so it does not compile.
         if (seen.has(files) || label.includes("/13-visibility-leak-guard/")) {
            continue;
         }
         seen.add(files);
         // Builds of two connections or files stand in the files' order.
         const texts = Object.fromEntries(
            [...files]
               .sort()
               .flatMap(([url, text]) =>
                  url.startsWith(folder)
                     ? [[url.slice(folder.length), text]]
                     : [],
               ),
         );
         try {
            const { asMade } = await proven(
               await open(texts, { on: typed(connections) }),
            );
            for (const [what, n] of Object.entries(counted(asMade))) {
               total[what] = (total[what] ?? 0) + n;
            }
         } catch (error) {
            wrong.push(`${label}: ${String((error as Error).message)}`);
         }
         await cleanup();
      }
   } finally {
      await closeCorpus();
   }
   expect(wrong).toEqual([]);
   expect(total.materialize).toBeGreaterThan(100);
}, 900_000);
