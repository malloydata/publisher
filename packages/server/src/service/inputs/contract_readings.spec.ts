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
import { Package } from "../package/package";
import {
   decodeContract,
   readingsThroughContract,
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
   const pkg = await Package.create("env", "shop", dir, config, false, {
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
         Package.create("env", "shop", dir, config, false, {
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
      const completed = await load({ contract: older });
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
