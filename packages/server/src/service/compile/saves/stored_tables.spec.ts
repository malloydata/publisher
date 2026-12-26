// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a version's file holds of its stored tables is the plan a load makes of
 * them, less what settings decide, and gives each table the address that the
 * load gives it, with no compile: over the packages of the repository, as they
 * are and with everything they can store declared stored.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   Malloy,
   MalloyConfig,
   type SQLSourceRequest,
} from "@malloydata/malloy";
import { afterEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { tempBuildPlanPackages } from "../../../test_helpers/incremental_test_harness";
import {
   DialectConnection,
   EVERY_KIND,
   nativeTypesOf,
   type StoredDialect,
   WAREHOUSES,
} from "../../../test_helpers/dialect_connection";
import {
   lacksItsData,
   malloyFilesOf,
   REPOSITORY,
   REPOSITORY_PACKAGES,
} from "../../../test_helpers/repository_packages";
import {
   withoutFolder,
   withSteadyNames,
} from "../../../test_helpers/steady_names";
import { TYPE_CONFIG_FIELD } from "../../address/connection_classes";
import { storedAddressOfFacts } from "../../address/stored_facts";
import stated from "../../address/compiler_output.json";
import { digest } from "../../address/digest";
import { UnknownConnectionKeys } from "../../address/stored_identity";
import { recordConnectionType } from "../../connections/connection_type";
import { COMPILE_ROOT } from "../../core/compile_root";
import type { PackagePlan } from "../../materialization/domain/package_plan";
import type { BuildPlanPackage } from "../../materialization/domain/plan_input";
import { upstreamTableKey } from "../../materialization/domain/upstream_schemas";
import {
   compilePackageBuildPlan,
   computeLoadPlan,
} from "../../materialization/plan/build_plan_compile";
import { readUpstreamSchemas } from "../../materialization/run/upstream_schema_read";
import * as accessClosure from "../../materialization/plan/access_closure";
import type { StoredTables } from "../../materialization/plan/stored_tables";
import {
   connectionStoredIdentity,
   storedAddressPortOf,
} from "../../package/stored_address_port";
import { hashPackageTreeWithFiles } from "../../versions/package_content_hash";
import type { GivenInput } from "./given_schemas";
import type { MissingInput } from "./model_keys";
import type { StoredTablesJob } from "./stored_tables_job";
import { VersionFiles } from "./version_file";
import { makeWholeSaves, writeVersionFile } from "./whole_saves";

const packages = tempBuildPlanPackages();
const cleanups: (() => unknown)[] = [];
afterEach(async () => {
   for (const cleanup of cleanups.splice(0)) await cleanup();
   await packages.cleanup();
});
const unknownKeys = new UnknownConnectionKeys(() => {});
const NAMES = { environmentName: "env", packageName: "pkg" };

/**
 * The package of `models`, with every other file of `from`, on an empty DuckDB.
 * `dialect`: on `wh` too, which compiles as it and is asked for nothing.
 */
async function open(
   models: Record<string, string>,
   { from, dialect }: { from?: string; dialect?: StoredDialect } = {},
) {
   const pkg = await packages.create(models);
   const folder = pkg.getPackagePath();
   if (from) fs.cpSync(from, folder, { recursive: true, force: false });
   const duckdb = recordConnectionType(
      new DuckDBConnection("duckdb", ":memory:", folder),
      "duckdb",
   );
   const connections = new Map([["duckdb", duckdb]]);
   if (dialect) {
      const { type, at } = WAREHOUSES[dialect];
      const settings = at ? { [at]: "one" } : {};
      connections.set(
         "wh",
         recordConnectionType(new DialectConnection(dialect, folder), type, {
            config: { name: "wh", type, [TYPE_CONFIG_FIELD[type]]: settings },
         }),
      );
   }
   for (const one of connections.values()) cleanups.push(() => one.close());
   const { files } = await hashPackageTreeWithFiles(folder);
   return { pkg, folder, duckdb, connections, dialect, files };
}
type Opened = Awaited<ReturnType<typeof open>>;

const typesRead = async (
   { duckdb, dialect }: Opened,
   tables: Parameters<typeof readUpstreamSchemas>[0]["tables"],
): ReturnType<typeof readUpstreamSchemas> => {
   if (dialect) {
      const columns = Object.entries(nativeTypesOf(dialect)).map(
         ([name, nativeType]) => ({ name, nativeType }),
      );
      return Object.fromEntries(
         tables.map((table) => [upstreamTableKey(table), { columns, dialect }]),
      );
   }
   return readUpstreamSchemas({
      tables,
      connection: async () => duckdb as never,
      refresh: true,
   });
};

/** The published version, as a load and a run plan it. */
function publishedOf(opened: Opened): BuildPlanPackage {
   const { pkg, folder, connections, files } = opened;
   const map = new FixedConnectionMap(connections, "duckdb");
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => map);
   return {
      ...pkg,
      getMalloyConfig: () => config,
      getMalloyConnection: async (name) => connections.get(name) as never,
      getVersionId: () => "1.0.0",
      readUpstreamSchemas: (tables) => typesRead(opened, tables),
      storedAddressPort: async () =>
         storedAddressPortOf({
            packagePath: folder,
            ...NAMES,
            versionId: "1.0.0",
            files,
            unknownKeys,
         }),
   };
}

/** The plan that a load of the published version makes. */
async function loadPlanOf(opened: Opened): Promise<PackagePlan> {
   return (await computeLoadPlan(publishedOf(opened))).packagePlan;
}

/** The version's file, as read back from disk. */
async function versionFileOf(
   opened: Opened,
   {
      withTypes = true,
      ...changes
   }: Partial<StoredTablesJob> & { withTypes?: boolean } = {},
) {
   const { folder, connections, files } = opened;
   const directory = fs.mkdtempSync(path.join(folder, "..", "saves-"));
   cleanups.push(() => fs.rmSync(directory, { recursive: true, force: true }));
   const read = async (missing: MissingInput[]) => {
      const inputs: GivenInput[] = [];
      for (const input of missing) {
         const connection = connections.get(input.connection)!;
         if (input.kind === "sql") {
            const { structDef, error } =
               await connection.fetchSchemaForSQLStruct(
                  {
                     type: "sql_select",
                     name: input.sql,
                     selectStr: input.sql,
                     connection: input.connection,
                     dialect: input.dialect,
                     fields: [],
                  } as unknown as SQLSourceRequest,
                  {},
               );
            if (!structDef) throw new Error(error);
            inputs.push({ ...input, schema: structDef });
         } else if (input.kind === "table") {
            const { schemas, errors } = await connection.fetchSchemaForTables(
               { table: input.name },
               {},
            );
            if (!schemas.table) throw new Error(errors.table);
            const table = {
               connectionName: input.connection,
               table: schemas.table.tablePath,
            };
            const types = (await typesRead(opened, [table]))[
               upstreamTableKey(table)
            ];
            inputs.push({
               ...input,
               schema: schemas.table,
               ...(withTypes && types && { types }),
            });
         }
      }
      return { inputs, connections: [] };
   };
   const saves = await makeWholeSaves(
      {
         folder,
         directory,
         paths: malloyFilesOf(folder),
         inputs: [],
         connections: [...connections].map(([name, { dialectName }]) => ({
            name,
            dialect: dialectName,
         })),
         queriesLimited: false,
         storedTables: {
            materialization: null,
            versionScoped: false,
            extractReaderStored: [],
            version: { id: "1.0.0", files },
            ...changes,
         },
      },
      read,
   );
   const versions = new VersionFiles(directory);
   const written = await writeVersionFile(versions, {
      ...saves,
      contentHash: "content",
      warnings: [],
   });
   const file = await versions.get(written!.key);
   if (!file.found) throw new Error(file.reason);
   const tables = file.version.storedTables!;
   if ("failed" in tables) throw new Error(tables.failed);
   const failed = saves.made.flatMap((one) =>
      one.state === "failed" ? one.failed.message : [],
   );
   return { tables, failed, ...written! };
}

type Planned = Pick<PackagePlan, "tables" | "plan">;

/** `held`, with each table's id in `plan` replaced by the first source it holds. */
function named<T>(held: T, plan: Planned): T {
   const sources: [string, { sourceEntityId?: string }][] = [
      plan.tables,
      plan.plan?.sources ?? {},
   ].flatMap((of) =>
      Object.entries(of as object).sort(([a], [b]) => (a < b ? -1 : 1)),
   );
   let text = JSON.stringify(held);
   for (const [sourceID, { sourceEntityId }] of sources) {
      if (sourceEntityId) {
         text = text.replaceAll(sourceEntityId, `table of ${sourceID}`);
      }
   }
   return JSON.parse(text) as T;
}

/** Each table's address, or that it has none, from the file alone. */
function addressesOf(
   { tables, plan }: StoredTables,
   { connections }: Opened,
   types: Readonly<Record<string, string>>,
) {
   const on = (name: string) => {
      const connection = connections.get(name)!;
      return {
         connectionIdentity: connectionStoredIdentity(
            name,
            connection,
            unknownKeys,
         ),
         dialect: types[name]!,
      };
   };
   return Object.fromEntries(
      Object.entries(tables).map(([sourceID, { address }]) => [
         sourceID,
         "untextable" in address
            ? undefined
            : storedAddressOfFacts(address, {
                 ...NAMES,
                 ...on(address.connectionName),
                 tableFold: plan.tableFolds[sourceID],
              }),
      ]),
   );
}

/** Hold the file to the load's plan. Answers the file's part and the addresses. */
async function proven(opened: Opened) {
   const {
      connectionDigests: _digests,
      connectionTypes,
      proxiedConnections: _proxied,
      managedConnections: _managed,
      addresses,
      compilerKeys: _keys,
      missingContainers: _missing,
      databaseSourceEligibility: { eligibleEntityIds, refused },
      ...rest
   } = await loadPlanOf(opened);
   const { tables } = await versionFileOf(opened);
   const made = named(
      { plan: tables.plan, ...tables.eligibility },
      tables.plan as Planned,
   );
   // They are for a table's refusal, so a file with none does not look for them.
   if (Object.keys(tables.tables).length === 0) {
      expect(tables.plan.accessReads).toEqual([]);
      rest.accessReads = [];
   }
   const loaded = named(
      { plan: rest, eligible: [...eligibleEntityIds], refused },
      rest,
   );
   expect(made.plan as unknown).toEqual(loaded.plan);
   expect(made.eligible.sort()).toEqual(loaded.eligible.sort());
   // By a handle that nothing else in the plan names.
   expect(Object.values(made.refused).sort()).toEqual(
      Object.values(loaded.refused).sort(),
   );

   const compiles = spyOn(Malloy, "compile");
   const fromFile = addressesOf(tables, opened, connectionTypes);
   expect(compiles).not.toHaveBeenCalled();
   compiles.mockRestore();
   for (const [sourceID, address] of Object.entries(addresses)) {
      expect({ sourceID, address: fromFile[sourceID] }).toEqual({
         sourceID,
         address: typeof address === "string" ? address : undefined,
      });
   }
   return { tables, addresses: fromFile };
}

const modelsIn = (dir: string, edit = (text: string) => text) =>
   Object.fromEntries(
      // Builds of two connections or files stand in the files' order.
      malloyFilesOf(dir)
         .sort()
         .map((file) => [
            file,
            edit(fs.readFileSync(path.join(dir, file), "utf8")),
         ]),
   );

/** `text` with every source, query and view of it declared stored. */
const allStored = (text: string) =>
   text
      .replace(/^(source|query): /gm, "#(materialize)\n$1: ")
      .replace(/^( +)(view: )/gm, "$1#(materialize)\n$1$2");

describe("a version's file holds the plan a load makes", () => {
   for (const dir of REPOSITORY_PACKAGES.filter((d) => !lacksItsData(d))) {
      it(`${path.relative(REPOSITORY, dir)}`, async () => {
         await proven(await open(modelsIn(dir), { from: dir }));
      }, 60_000);
   }
   for (const [example, atLeast] of [
      ["storefront", 10],
      ["governed-analytics", 1],
      ["clinical-records", 5],
      ["html-data-app", 1],
   ] as const) {
      it(`examples/${example}, everything stored`, async () => {
         const dir = path.join(REPOSITORY, "examples", example);
         const { addresses } = await proven(
            await open(modelsIn(dir, allStored), { from: dir }),
         );
         expect(Object.keys(addresses).length).toBeGreaterThanOrEqual(atLeast);
      }, 60_000);
   }
});

const SHOP = `source: orders is duckdb.sql("SELECT 1 AS id, 'CA' AS state, 2.5 AS amount") extend {
  measure: n is count()
}
`;
const STORES = `import { orders } from "base.malloy"
#(materialize) name="one"
source: by_state is orders -> { group_by: state; aggregate: n }
#(materialize) name="two"
source: same_by_state is orders -> { group_by: state; aggregate: n }
source: sales is orders extend {
  #(rollup) grain=["state"]
  measure: total is amount.sum()
  #(materialize)
  view: totals is { group_by: state; aggregate: total }
}
#(materialize)
query: asked is orders -> { group_by: id }
source: more is sales extend { dimension: twice is amount * 2 }
source: joined is orders extend { join_one: sales on id = sales.id }
`;
const READS = `import "base.malloy"
import "stores.malloy"
source: plain is orders
export { sales, more, joined, plain }
`;
const MODELS = {
   "base.malloy": SHOP,
   "stores.malloy": STORES,
   "reads.malloy": READS,
};
const nameOf = (sourceID: string) => sourceID.split("@")[0]!;

describe("on each dialect that stores a table, the same", () => {
   for (const dialect of Object.keys(WAREHOUSES) as StoredDialect[]) {
      it(
         dialect,
         async () => {
            const opened = await open({ "m.malloy": EVERY_KIND }, { dialect });
            const { tables, addresses } = await proven(opened);
            expect(Object.values(addresses)).not.toContain(undefined);
            expect(Object.keys(addresses).length).toBeGreaterThanOrEqual(6);
            const placed = Object.values(tables.tables).filter((t) => t.target);
            expect(placed.length).toBeGreaterThan(0);
            expect(Object.values(tables.tables).some((t) => t.authorSql)).toBe(
               true,
            );
         },
         60_000,
      );
   }
});

/** What {@link EVERY_KIND} lacks: an index, a gate, tables that are refused, and one refreshed in parts. */
const BESIDE = `##! experimental.givens
import "m.malloy"
given: TEAMS :: string[]
source: indexed is plain extend {
  #(index)
  dimension: label is category
}
#(authorize) 'a' in $TEAMS
source: gated is plain extend { dimension: again is category }
#(access_filter) category in $TEAMS
source: rows is plain extend { join_one: over_plain on category = over_plain.category }
#(materialize) name="s.bounded"
source: bounded is orders -> { group_by: category; where: amount > $LEAST }
#(materialize) name="s.plain"
source: same_name is orders -> { group_by: id }
#(materialize) name="s.over_gated"
source: over_gated is gated -> { group_by: again }
#(materialize) name="s.in_parts" refresh="incremental" watermark="id" merge_key=["category"] freshness.window="24h" freshness.max="48h" freshness.fallback="live"
source: in_parts is orders -> { group_by: id, category }
`;

it("the release's own part in a version's key says what is planned", async () => {
   const planned = await Promise.all(
      (Object.keys(WAREHOUSES) as StoredDialect[])
         .sort()
         .map(async (dialect) => {
            const opened = await open(
               { "m.malloy": EVERY_KIND, "beside.malloy": BESIDE },
               { dialect },
            );
            const { tables, failed } = await versionFileOf(opened, {
               materialization: { schedule: "0 6 * * *" },
            });
            expect(failed).toEqual([]);
            const { plan, eligibility, indexes, entryPoints } = tables;
            const kinds = {
               inParts: Object.values(plan.plan?.sources ?? {}).some(
                  ({ name }) => name === "in_parts",
               ),
               indexes: indexes.length > 0,
               gated: entryPoints.some(({ gated }) => gated),
               refused:
                  Object.keys({
                     ...plan.plan?.refusedSources,
                     ...eligibility.refused,
                  }).length > 0,
            };
            expect({ dialect, ...kinds }).toEqual({
               dialect,
               indexes: true,
               gated: true,
               refused: true,
               // The others refuse it.
               inParts: /^(duckdb|postgres|snowflake|standardsql)$/.test(
                  dialect,
               ),
            });
            return withoutFolder(withSteadyNames(tables), COMPILE_ROOT);
         }),
   );
   expect(
      digest(["planned", ...planned]),
      "This change can give a version another plan of its stored tables, so servers must plan theirs again. " +
         "Write the received value into packages/server/src/service/address/compiler_output.json. " +
         'For a change of the plan that this value does not show, add a sentence to its "planChanges".',
   ).toBe(stated.storedTables);
}, 60_000);

describe("the facts of a version's stored tables", () => {
   it("walk the models for what access reads only where a table is planned", async () => {
      const walks = spyOn(accessClosure, "collectAccessReads");
      try {
         const plain = MODELS["stores.malloy"].replaceAll(/^ *#\(.*\n/gm, "");
         await versionFileOf(
            await open({ "base.malloy": SHOP, "stores.malloy": plain }),
         );
         expect(walks).not.toHaveBeenCalled();
         await versionFileOf(await open(MODELS));
         expect(walks).toHaveBeenCalledTimes(Object.keys(MODELS).length);
      } finally {
         walks.mockRestore();
      }
   });

   it("give two tables of one content with two names two addresses", async () => {
      const { tables, addresses } = await proven(await open(MODELS));
      expect(Object.keys(tables.plan.tableFolds).map(nameOf).sort()).toEqual([
         "by_state",
         "same_by_state",
      ]);
      const of = Object.fromEntries(
         Object.entries(addresses).map(([id, one]) => [nameOf(id), one]),
      );
      expect(of.by_state).toMatch(/^[0-9a-f]{64}$/);
      expect(of.same_by_state).toMatch(/^[0-9a-f]{64}$/);
      expect(of.same_by_state).not.toBe(of.by_state);
   });

   it("give the address of a table that the plan refuses once it is known", async () => {
      const opened = await open({
         "base.malloy": SHOP,
         "m.malloy": `import "base.malloy"
#(materialize) name="same"
source: one is orders -> { group_by: state }
#(materialize) name="same"
source: two is orders -> { group_by: id }
#(materialize)
source: over_one is one -> { aggregate: rows is count() }
#(materialize)
source: good is orders -> { aggregate: n }
`,
      });
      const { textAddresses, connectionTypes } = await compilePackageBuildPlan(
         publishedOf(opened),
      );
      const { tables } = await versionFileOf(opened);
      const names = (of: object) => Object.keys(of).map(nameOf).sort();
      expect(names(tables.plan.tables)).toEqual(["good"]);
      expect(names(tables.tables)).toEqual(["good", "one", "over_one", "two"]);
      const fromFile = addressesOf(tables, opened, connectionTypes!);
      expect(Object.values(fromFile)).not.toContain(undefined);
      expect(fromFile).toEqual(textAddresses as typeof fromFile);
   });

   it("name what each file reads of the tables", async () => {
      const { tables } = await versionFileOf(await open(MODELS));
      const readers = tables.readers.map(({ modelPath, name, tables }) => [
         modelPath,
         name,
         tables.map(nameOf).sort(),
      ]);
      const [, , ofSales] = readers.find(([, name]) => name === "sales")!;
      expect(ofSales).toHaveLength(2);
      expect(readers.map(([path, name]) => `${path} ${name}`).sort()).toEqual([
         "reads.malloy asked",
         "reads.malloy sales",
         "stores.malloy asked",
         "stores.malloy sales",
      ]);
      const reads = Object.fromEntries(
         tables.entryPoints
            .filter(({ modelPath }) => modelPath === "reads.malloy")
            .map(({ name, reads }) => [name, reads.map(nameOf)]),
      );
      expect(Object.keys(reads).sort()).toEqual([
         "joined",
         "more",
         "plain",
         "sales",
      ]);
      expect(reads.plain).toEqual([]);
      for (const name of ["joined", "more", "sales"]) {
         expect(reads[name]).toContain("sales");
      }
   });

   it("name the tables that a build reads, and not one that only a read joins", async () => {
      const { tables } = await versionFileOf(
         await open({
            "base.malloy": SHOP,
            "m.malloy": `import "base.malloy"
#(materialize)
source: base_of is orders -> { group_by: state; aggregate: n }
#(materialize)
source: over_it is base_of -> { group_by: state }
#(materialize)
source: beside is orders -> { group_by: state } extend { join_one: base_of on state = base_of.state }
`,
         }),
      );
      expect(
         Object.entries(tables.tables)
            .map(([id, { builtOver }]) => [nameOf(id), builtOver?.map(nameOf)])
            .sort(),
      ).toEqual([
         ["base_of", undefined],
         ["beside", undefined],
         ["over_it", ["base_of"]],
      ]);
   });

   it("name each source's primary key, and none where nothing is stored", async () => {
      const keysOf = async (declared: string) => {
         const { tables } = await versionFileOf(
            await open({
               "m.malloy": `source: orders is duckdb.sql("SELECT 1 AS id") extend { primary_key: id }
source: more is orders extend { join_one: orders on id = orders.id }
source: none is duckdb.sql("SELECT 2 AS id")
${declared}query: asked is orders -> { group_by: id }
`,
            }),
         );
         return Object.entries(tables.primaryKeys).map(([id, key]) => [
            nameOf(id),
            key,
         ]);
      };
      expect(await keysOf("#(materialize)\n")).toEqual([
         ["more", "id"],
         ["orders", "id"],
      ]);
      expect(await keysOf("")).toEqual([]);
   });

   it("move the version's key with what they were made from, and not the models'", async () => {
      const opened = await open(MODELS);
      const keys = [
         await versionFileOf(opened),
         await versionFileOf(opened),
         await versionFileOf(opened, { versionScoped: true }),
         await versionFileOf(opened, {
            materialization: { schedule: "@daily" },
         }),
         await versionFileOf(opened, { version: { id: "1.0.0" } }),
         await versionFileOf(opened, { version: { id: "1.0.1" } }),
      ].map(({ inputsHash }) => inputsHash);
      expect(keys[1]).toBe(keys[0]!);
      expect(new Set(keys).size).toBe(5);
   });

   it("hold an upstream's types, and the version where none were read of what may be a file", async () => {
      const at = async (type: string, withTypes: boolean) => {
         const opened = await open({
            "m.malloy": `#(materialize)
source: rows is duckdb.table('t') -> { group_by: id }
`,
         });
         await opened.duckdb.runSQL(`CREATE TABLE t (id ${type})`);
         const { tables, inputsHash } = await versionFileOf(opened, {
            withTypes,
         });
         const [table] = Object.values(tables.tables);
         return { inputsHash, address: table!.address };
      };
      // Malloy reads one type of both.
      const one = await at("DECIMAL(12,4)", true);
      const two = await at("DECIMAL(12,2)", true);
      expect(one.address).toHaveProperty("upstream");
      expect(two.address).not.toEqual(one.address);
      expect(two.inputsHash).not.toBe(one.inputsHash);
      // Its name may be a file's of the package, so the version stands for it.
      expect((await at("DECIMAL(12,4)", false)).address).toMatchObject({
         packageFiles: [{ path: "t", versionId: "1.0.0" }],
      });
   });
});
