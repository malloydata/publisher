// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A table in a DuckLake database is an input like any other (docs/inputs.md,
// §4): the binding check reads it, so a column dropped or retyped there, or
// the table dropped, refuses the sources that read it with the load's
// finding, and its siblings keep serving. A DuckLake connection reads a
// table under its own catalog (`lake.<path>`), which is not the extract
// target's "answered at another address": only the extract binder's own
// addresses are skipped. Run against a real DuckLake catalog on local files.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { mkdirSync } from "fs";
import { join } from "path";
import type { components } from "../../api";
import { SourceRefusedError } from "../../errors";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import { unrecordedAudit } from "../access_record";
import { buildEnvironmentMalloyConfig } from "../connection";
import { DUCKLAKE } from "../dialects/ducklake";
import * as lockdown from "../duckdb_lockdown";
import { Package } from "../package";
import { setInputCheckModeForTests } from "./binding_check";
import type { PackageLoadInputs, VersionContract } from "./contract";

usePackageLoadPool();

const lakeConnection = {
   name: "lake",
   type: "ducklake",
   ducklakeConnection: {
      catalog: {
         postgresConnection: { host: "h", databaseName: "d", userName: "u" },
      },
      storage: { bucketUrl: "unused/" },
   },
} as components["schemas"]["Connection"];

const temp = writeTempPackage(
   {
      "lake.malloy": `
source: orders is lake.table('orders') extend {
   measure: revenue is amount.sum()
}
source: customers is lake.table('customers')
`,
   },
   { name: "lakeshop" },
);
const catalogFile = join(temp.dir, "catalog.ducklake");
const data = join(temp.dir, "lake-data");
const loaded: { pkg: Package; release: () => Promise<void> }[] = [];
let contract: VersionContract;
/** The connection each load configures: managed or not. */
let connection = lakeConnection;
let attachSpy: { mockRestore(): void };

async function attach(session: DuckDBConnection, alias: string) {
   await session.runSQL("INSTALL ducklake");
   await session.runSQL("LOAD ducklake");
   await session.runSQL(
      `ATTACH 'ducklake:${catalogFile}' AS "${alias}" (DATA_PATH '${data}/')`,
   );
   lockdown.allowForLockdown(session, data);
   return true;
}

/** Runs `statements` against the catalog from a session of its own, then detaches. */
async function onLake(...statements: string[]): Promise<void> {
   const seed = new DuckDBConnection(
      "seed",
      join(temp.dir, `seed-${Date.now()}-${Math.random()}.duckdb`),
   );
   try {
      await attach(seed, "lake");
      for (const sql of [...statements, "DETACH lake"]) await seed.runSQL(sql);
   } finally {
      await seed.close();
   }
}

/** Every package loaded so far, released, so the catalog has no other session on it. */
async function releaseAll(): Promise<void> {
   for (const { release } of loaded.splice(0)) await release();
}

async function load(inputs?: PackageLoadInputs): Promise<Package> {
   const env = buildEnvironmentMalloyConfig([connection], temp.dir);
   const pkg = await Package.create(
      "env",
      "lakeshop",
      temp.dir,
      env.malloyConfig,
      false,
      { versionId: "1.0.0", ...(inputs ? { inputs } : {}) },
   );
   loaded.push({
      pkg,
      release: async () => {
         await pkg.releaseConnections();
         await env.releaseConnections();
      },
   });
   return pkg;
}

function run(pkg: Package, query: string) {
   return pkg.getModel("lake.malloy")!.runQuery(unrecordedAudit(), {
      query,
      filterParams: {},
      responseShape: "compact",
   });
}

async function refusalOf(pkg: Package, query: string): Promise<string> {
   const error = await run(pkg, query).catch((e: unknown) => e);
   expect(error).toBeInstanceOf(SourceRefusedError);
   return (error as SourceRefusedError).finding.code;
}

async function resetLake(): Promise<void> {
   await onLake(
      "DROP TABLE IF EXISTS lake.orders",
      "DROP TABLE IF EXISTS lake.customers",
      "CREATE TABLE lake.orders AS SELECT 1 AS id, 2.5::DOUBLE AS amount",
      "CREATE TABLE lake.customers AS SELECT 7 AS id, 'ann' AS name",
   );
}

beforeAll(async () => {
   mkdirSync(data, { recursive: true });
   attachSpy = spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
      (session, alias) => attach(session as DuckDBConnection, alias),
   );
   await resetLake();
});

afterEach(async () => {
   setInputCheckModeForTests(undefined);
   await releaseAll();
   await resetLake();
});

afterAll(async () => {
   await releaseAll();
   attachSpy.mockRestore();
   temp.cleanup();
});

describe.each([
   ["not managed", lakeConnection],
   ["managed", { ...lakeConnection, managed: true }],
] as const)("a table in a DuckLake database %s, under enforce", (_, lake) => {
   beforeAll(async () => {
      connection = lake;
      contract = (await load()).getInputContract()!;
      await releaseAll();
   });

   it("is held in the version's contract under the path the model reads", () => {
      expect(
         contract.inputs
            .filter((i) => i.connectionName === "lake")
            .map((i) => i.handle)
            .sort(),
      ).toEqual(["lake.customers", "lake.orders"]);
   });

   it("is refused when a column it read is dropped, its sibling serves, and it heals", async () => {
      setInputCheckModeForTests("enforce");
      await onLake("ALTER TABLE lake.orders DROP COLUMN amount");
      const refused = await load({ contract });
      expect(refused.refusedInputCount()).toBe(1);
      expect(
         await refusalOf(refused, "run: orders -> { aggregate: n is count() }"),
      ).toBe("load-type-field-missing");
      const served = await run(refused, "run: customers -> { group_by: name }");
      expect(JSON.stringify(served)).toContain("ann");
      const verdicts = refused.getInputVerdicts();
      await releaseAll();

      await onLake("ALTER TABLE lake.orders ADD COLUMN amount DOUBLE");
      const healed = await load({ contract, previousVerdicts: verdicts });
      const verdict = [...(healed.getInputVerdicts()?.values() ?? [])].find(
         (v) => v.handle === "lake.orders",
      );
      expect(verdict).toMatchObject({ verdict: "bound", reason: "healed" });
      const answer = await run(
         healed,
         "run: orders -> { aggregate: n is count() }",
      );
      expect(JSON.stringify(answer)).toContain("1");
   });

   it("is refused when a column it read is retyped", async () => {
      setInputCheckModeForTests("enforce");
      await onLake(
         "DROP TABLE lake.orders",
         "CREATE TABLE lake.orders AS SELECT 1 AS id, 'x' AS amount",
      );
      const pkg = await load({ contract });
      expect(
         await refusalOf(pkg, "run: orders -> { aggregate: n is count() }"),
      ).toMatch(/^load-type-field-/);
   });

   it("is refused when the table is dropped", async () => {
      setInputCheckModeForTests("enforce");
      await onLake("DROP TABLE lake.orders");
      const pkg = await load({ contract });
      expect(pkg.refusedInputCount()).toBe(1);
      expect(
         await refusalOf(pkg, "run: orders -> { aggregate: n is count() }"),
      ).toBe("load-table-missing");
      const served = await run(pkg, "run: customers -> { group_by: name }");
      expect(JSON.stringify(served)).toContain("ann");
   });
});
