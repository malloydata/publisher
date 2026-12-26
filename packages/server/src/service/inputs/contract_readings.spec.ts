// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A version's contract holds the native types its build plan's tables are
// addressed by (docs/inputs.md, §2), so a plan derived later names the same
// tables with no catalog read, whatever the warehouse holds by then.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import { recordConnectionsAsConfigured } from "../connections/connection_type";
import { compileRunPlan } from "../materialization/run/run_plan";
import * as schemaReads from "../materialization/run/upstream_schema_read";
import { packageFromFolder } from "../package/load_package";
import type { Package } from "../package/package";
import {
   decodeContract,
   readingsThroughContract,
   tablesLackingNativeTypes,
   upstreamTypesUnreadMessage,
   withNativeTypes,
   withReadingsNow,
   withUpstreamReadings,
   type PackageLoadInputs,
   type VersionContract,
} from "./contract";

usePackageLoadPool();

const MODEL = `##! experimental.persistence
#(materialize)
source: over_table is lake.table('t') -> { group_by: k; aggregate: n is count() }
#(materialize)
source: over_sql is lake.sql("""SELECT k, v FROM t""") -> { group_by: k; aggregate: total is v.sum() }
`;
const T = JSON.stringify(["lake", "t"]);

let dir: string;
let lake: DuckDBConnection;
const loaded: Package[] = [];

const open = () => new DuckDBConnection("lake", path.join(dir, "lake.duckdb"));

/**
 * A restart, as far as readings go: they are kept per connection object. The
 * one before stays open for what a load left running on it.
 */
const opened: DuckDBConnection[] = [];
function restart(): void {
   opened.push(lake);
   lake = open();
}

async function load(inputs?: PackageLoadInputs): Promise<Package> {
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => ({
      lookupConnection: (name?: string) =>
         new FixedConnectionMap(
            new Map([["lake", lake]]),
            "lake",
         ).lookupConnection(name),
   }));
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "shop",
      packagePath: dir,
      connections: config,
      versionId: "1.0.0",
      ...(inputs ? { inputs } : {}),
   });
   loaded.push(pkg);
   return pkg;
}

function addresses(pkg: Package): Record<string, string | undefined> {
   const sources = Object.values(pkg.getBuildPlan()?.sources ?? {});
   const out = Object.fromEntries(
      sources.map((s) => [s.name, s.sourceEntityId]),
   );
   expect(Object.keys(out).sort()).toEqual(["over_sql", "over_table"]);
   return out;
}

async function table(columns = "1::INTEGER AS k, 1::INTEGER AS v") {
   await lake.runSQL(`CREATE OR REPLACE TABLE t AS SELECT ${columns}`);
}

beforeAll(async () => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "contract-readings-"));
   writePackageFiles(
      dir,
      { "m.malloy": MODEL },
      { manifest: { name: "shop" } },
   );
   lake = open();
   await table();
});

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   for (const c of [...opened, lake]) await c.close();
   fs.rmSync(dir, { recursive: true, force: true });
});

describe("the upstream types a contract holds", () => {
   let first: Package;
   let contract: VersionContract;

   beforeAll(async () => {
      first = await load();
      contract = first.getInputContract()!;
   });

   it("are the plan's own, captured with the version", () => {
      expect(contract.formatVersion).toBe(1);
      expect(contract.upstreamSchemas).toEqual({
         [T]: {
            columns: [
               { name: "k", nativeType: "INTEGER" },
               { name: "v", nativeType: "INTEGER" },
            ],
            dialect: "duckdb",
         },
      });
      expect(first.completedInputContract()).toBe(false);
   });

   it("address its tables after a restart, whatever the columns are by then", async () => {
      await table("1::BIGINT AS k, 1::DOUBLE AS v");
      restart();
      const again = await load({ contract });
      expect(addresses(again)).toEqual(addresses(first));
      expect(again.completedInputContract()).toBe(false);
      await table();
   });

   it("plan its tables while the upstream table is gone", async () => {
      await lake.runSQL("DROP TABLE t");
      restart();
      expect(addresses(await load({ contract }))).toEqual(addresses(first));
      await table();
   });

   it("compile and plan the version while its connection does not open", async () => {
      const down = new Error("connect ECONNREFUSED");
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(() => ({
         lookupConnection: async () => {
            throw down;
         },
      }));
      recordConnectionsAsConfigured(config, async (name) =>
         name === "lake" ? lake : undefined,
      );
      const load = (contract?: VersionContract) =>
         packageFromFolder({
            environmentName: "env",
            packageName: "shop",
            packagePath: dir,
            connections: config,
            versionId: "1.0.0",
            ...(contract ? { inputs: { contract } } : {}),
         });
      const pkg = await load(contract);
      loaded.push(pkg);
      expect(addresses(pkg)).toEqual(addresses(first));
      expect(pkg.getModel("m.malloy")!.getSources()!.length).toBe(2);
      // With no contract the compile reads the database, and fails with it.
      await expect(load()).rejects.toThrow("ECONNREFUSED");
   });

   it("address a plan derived again, and a run's own plan, with no column read", async () => {
      const pkg = await load({ contract });
      await table("1::BIGINT AS k, 1::DOUBLE AS v");
      restart();
      // The prototype that defines them, which a spy must be on.
      const base = Object.getPrototypeOf(
         Object.getPrototypeOf(DuckDBConnection.prototype),
      ) as DuckDBConnection;
      const read = spyOn(base, "fetchSchemaForTables");
      const readSql = spyOn(base, "fetchSchemaForSQLStruct");
      try {
         pkg.markBuildPlanStale(["lake"]);
         expect(await pkg.refreshBuildPlan({ refreshSchemas: true })).toBe(
            true,
         );
         expect(addresses(pkg)).toEqual(addresses(first));
         const { packagePlan } = await compileRunPlan(pkg);
         expect(
            Object.values(packagePlan.plan?.sources ?? {})
               .map((s) => s.sourceEntityId)
               .sort(),
         ).toEqual(Object.values(addresses(first)).sort() as string[]);
         expect(read).not.toHaveBeenCalled();
         expect(readSql).not.toHaveBeenCalled();
      } finally {
         read.mockRestore();
         readSql.mockRestore();
      }
      await table();
   });

   it("are read once for a contract captured before they were kept", async () => {
      const { upstreamSchemas: _none, ...older } = contract;
      restart();
      const completed = await load({ contract: older, completes: true });
      expect(addresses(completed)).toEqual(addresses(first));
      expect(completed.completedInputContract()).toBe(true);
      expect(completed.capturedInputContract()).toBe(false);
      expect(completed.getInputContract()).toEqual(contract);
   });

   it("are not kept for a contract this release left inputs out of", async () => {
      const { upstreamSchemas: _none, ...older } = contract;
      const partly = await load({
         contract: older,
         skippedInputs: [{ index: 9, why: "a later kind" }],
      });
      expect(partly.completedInputContract()).toBe(false);
   });
});

describe("a column that the catalog hides", () => {
   it("leaves a source that reads it with no plan, at a new publish and later", async () => {
      const hides = path.join(dir, "hides");
      fs.mkdirSync(hides);
      writePackageFiles(
         hides,
         {
            "m.malloy": `##! experimental { persistence sql_functions }
#(materialize)
source: other is lake.table('t') -> { group_by: k }
#(materialize)
source: named is lake.table('t') -> { group_by: k, v }
#(materialize)
source: opaque is lake.table('t') -> { group_by: x is sql_number("\${v} + 1") }
`,
         },
         { manifest: { name: "hides" } },
      );
      restart();
      const real = schemaReads.readUpstreamSchemas;
      const read = spyOn(schemaReads, "readUpstreamSchemas").mockImplementation(
         async (args) =>
            Object.fromEntries(
               Object.entries(await real(args)).map(([key, reading]) => [
                  key,
                  "columns" in reading
                     ? {
                          ...reading,
                          columns: reading.columns.filter(
                             (c) => c.name !== "v",
                          ),
                       }
                     : reading,
               ]),
            ),
      );
      try {
         const planned = async (inputs?: PackageLoadInputs) => {
            const config = new MalloyConfig({ connections: {} });
            config.wrapConnections(() => ({
               lookupConnection: (name?: string) =>
                  new FixedConnectionMap(
                     new Map([["lake", lake]]),
                     "lake",
                  ).lookupConnection(name),
            }));
            const pkg = await packageFromFolder({
               environmentName: "env",
               packageName: "hides",
               packagePath: hides,
               connections: config,
               versionId: "1.0.0",
               ...(inputs ? { inputs } : {}),
            });
            loaded.push(pkg);
            const names = Object.values(pkg.getBuildPlan()?.sources ?? {}).map(
               (s) => s.name,
            );
            return { names, contract: pkg.getInputContract()! };
         };
         const { names, contract } = await planned({ isNewPublish: true });
         expect(names).toEqual(["other"]);
         expect((await planned({ contract })).names).toEqual(["other"]);
         // One published before 0.31.0 keeps what it stores.
         const all = ["named", "opaque", "other"];
         expect((await planned()).names.sort()).toEqual(all);
      } finally {
         read.mockRestore();
      }
   });
});

describe("the native types a capture's catalog read did not get", () => {
   /** `contract` as captured when the catalog read failed. */
   const without = (contract: VersionContract): VersionContract => {
      const { upstreamSchemas: _none, ...rest } = contract;
      return {
         ...rest,
         inputs: rest.inputs.map((i) => ({
            ...i,
            columns: i.columns.map(({ nativeType: _type, ...c }) => c),
         })),
      };
   };

   it("are read again by the load that captures it", async () => {
      restart();
      const whole = (await load()).getInputContract()!;
      restart();
      const real = schemaReads.readUpstreamSchemas;
      // The plan's read and the capture's fail; the next one answers.
      let failing = 2;
      const read = spyOn(schemaReads, "readUpstreamSchemas").mockImplementation(
         async (args) =>
            failing-- > 0
               ? Object.fromEntries(
                    args.tables.map((t) => [
                       JSON.stringify([t.connectionName, t.table]),
                       { unread: "catalog_query_failed" as const },
                    ]),
                 )
               : real(args),
      );
      try {
         const captured = (await load()).getInputContract()!;
         expect(read).toHaveBeenCalledTimes(3);
         expect(captured.inputs).toEqual(whole.inputs);
         expect(captured.upstreamSchemas).toEqual(whole.upstreamSchemas);
      } finally {
         read.mockRestore();
      }
   });

   it("are read once by a later load of a contract this server keeps, and never by a host's", async () => {
      restart();
      const whole = (await load()).getInputContract()!;
      restart();
      const completed = await load({
         contract: without(whole),
         completes: true,
      });
      expect(completed.completedInputContract()).toBe(true);
      expect(completed.getInputContract()).toEqual(whole);

      const hosts = await load({ contract: without(whole) });
      expect(hosts.completedInputContract()).toBe(false);
      expect(hosts.getInputContract()).toEqual(without(whole));
   });

   it("are not taken from a table that changed since", async () => {
      restart();
      const whole = (await load()).getInputContract()!;
      await table("'x' AS k, 1::INTEGER AS v");
      restart();
      const drifted = await load({
         contract: without(whole),
         completes: true,
      });
      expect(drifted.getInputContract()!.inputs).toEqual(without(whole).inputs);
      await table();
   });

   it("fill only a column with none, from a reading the contract holds", () => {
      const held = {
         formatVersion: 1 as const,
         capturedAt: "2026-01-01T00:00:00.000Z",
         inputs: [
            {
               connectionName: "lake",
               handle: "t",
               kind: "table" as const,
               origin: "inferred" as const,
               columns: [
                  { name: "k", type: "number", nativeType: "INTEGER" },
                  { name: "v", type: "number" },
               ],
            },
         ],
         upstreamSchemas: {
            [T]: {
               columns: [
                  { name: "k", nativeType: "BIGINT" },
                  { name: "v", nativeType: "DOUBLE" },
               ],
            },
         },
      };
      expect(withNativeTypes(held).inputs[0].columns).toEqual([
         { name: "k", type: "number", nativeType: "INTEGER" },
         { name: "v", type: "number", nativeType: "DOUBLE" },
      ]);
      expect(withNativeTypes(held, () => true)).toBe(held);
      // A table no catalog can describe is not asked for again.
      expect(
         tablesLackingNativeTypes({
            ...held,
            upstreamSchemas: { [T]: { unread: "not_found" } },
         }),
      ).toEqual([]);
   });
});

describe("a contract's upstream readings", () => {
   const base: VersionContract = {
      formatVersion: 1,
      capturedAt: "2026-01-01T00:00:00.000Z",
      inputs: [],
   };
   const int = { columns: [{ name: "k", nativeType: "INTEGER" }] };
   const big = { columns: [{ name: "k", nativeType: "BIGINT" }] };
   const U = JSON.stringify(["lake", "u"]);

   it("are never changed, and never a failed read", () => {
      const held = { ...base, upstreamSchemas: { [T]: int } };
      expect(withUpstreamReadings(held, { [T]: big })).toBe(held);
      expect(
         withUpstreamReadings(held, {
            [U]: { unread: "catalog_query_failed" },
         }),
      ).toBe(held);
      // What the catalog holds is a reading: a table it cannot describe.
      expect(
         withUpstreamReadings(held, { [U]: { unread: "not_found" } })
            .upstreamSchemas,
      ).toEqual({ [T]: int, [U]: { unread: "not_found" } });
   });

   it("are never an earlier reading that stands in for a newer one", () => {
      expect(
         withUpstreamReadings(base, { [T]: { ...int, standIn: true } }),
      ).toBe(base);
   });

   it("are what the tables hold now, and none where that is not known or not what the plan read", () => {
      const t = { connectionName: "lake", table: "t" };
      const u = { connectionName: "lake", table: "u" };
      const failed = { unread: "catalog_query_failed" as const };
      const now = (before: object, after: object) =>
         withReadingsNow({ [T]: before, [U]: big } as never, [t], {
            [T]: after,
         } as never);
      expect(now(int, int)).toEqual({ [T]: int, [U]: big });
      expect(now(int, big)).toEqual({ [U]: big });
      expect(now(int, failed)).toEqual({ [U]: big });
      expect(now({ ...int, standIn: true }, int)).toEqual({
         [T]: int,
         [U]: big,
      });
      // A table the plan could not read moves no address.
      expect(now(failed, int)).toEqual({ [T]: int, [U]: big });
      expect(withReadingsNow({}, [u], { [U]: big })).toEqual({ [U]: big });
   });

   it("decode without the ones that are not a catalog's reading", () => {
      const decode = (upstreamSchemas: unknown) =>
         decodeContract(
            JSON.parse(JSON.stringify({ ...base, upstreamSchemas })),
         ).upstreamSchemas;
      expect(
         decode({
            [T]: { ...int, dialect: "duckdb" },
            a: { unread: "catalog_query_failed" },
            b: { columns: [{ name: "k" }] },
            c: 7,
         }),
      ).toEqual({ [T]: { ...int, dialect: "duckdb" } });
      expect(decode([])).toBeUndefined();
      expect(decode("x")).toBeUndefined();
   });

   it("keep any type a catalog gives, which no column takes unless it is safe in SQL", () => {
      const columns = [
         "STRUCT<update STRING>",
         `STRUCT<${"a_member INT64, ".repeat(100)}z INT64>`,
         "DOUBLE",
      ].map((nativeType, i) => ({ name: `c${i}`, nativeType }));
      const { upstreamSchemas } = decodeContract(
         JSON.parse(
            JSON.stringify({ ...base, upstreamSchemas: { [T]: { columns } } }),
         ),
      );
      expect(upstreamSchemas).toEqual({ [T]: { columns } });
      const contract = withNativeTypes({
         ...base,
         inputs: [
            {
               connectionName: "lake",
               kind: "table",
               handle: "t",
               origin: "inferred",
               columns: columns.map(({ name }) => ({ name, type: "string" })),
            },
         ],
         upstreamSchemas,
      });
      expect(contract.inputs[0].columns.map((c) => c.nativeType)).toEqual([
         undefined,
         undefined,
         "DOUBLE",
      ]);
      expect(tablesLackingNativeTypes(contract)).toEqual([]);
   });

   it("that are missing are named with no storage location or credential", () => {
      const message = upstreamTypesUnreadMessage([
         { connectionName: "lake", table: "main.orders" },
         {
            connectionName: "duckdb",
            table: "s3://private-bucket/orders.parquet?X-Amz-Signature=c0ffee",
         },
         {
            connectionName: "duckdb",
            table: "https://u:hunter2@files.example.com/orders.csv?sig=c0ffee",
         },
      ]);
      expect(message).toContain('"main.orders" (connection "lake")');
      expect(message).not.toMatch(/private-bucket|c0ffee|hunter2/);
   });

   it("answer a plan, which reads only what they lack", async () => {
      const asked: unknown[] = [];
      const read = async (
         tables: { connectionName: string; table: string }[],
      ) => {
         asked.push(...tables.map((t) => t.table));
         return { [U]: big };
      };
      const t = { connectionName: "lake", table: "t" };
      const u = { connectionName: "lake", table: "u" };
      const held = { upstreamSchemas: { [T]: int } };
      expect(await readingsThroughContract(held, [t, u], read)).toEqual({
         [T]: int,
         [U]: big,
      });
      expect(asked).toEqual(["u"]);
      await readingsThroughContract(held, [t], read);
      expect(asked).toEqual(["u"]);
   });
});
