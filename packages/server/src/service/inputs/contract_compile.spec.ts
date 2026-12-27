// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The contract-backed connection (docs/inputs.md, §8): a published version
// with a stored contract compiles against it, never a live schema fetch, and
// compiles exactly as it did live when the contract was captured.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as path from "path";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import type { Package } from "../package/package";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import type { PackageLoadInputs, VersionContract } from "./contract";
import { setInputCheckModeForTests } from "./binding_check";

usePackageLoadPool();

const ORDERS = `SELECT * FROM (VALUES
   (1::BIGINT, 'x', 0.5::DOUBLE, 'a'), (9007199254740993, 'y', 1.5, 'b'))
   AS t(id, region, discount, note)`;
const FILES = {
   "orders.malloy": `source: orders is wh.table('orders') extend {
   dimension: discounted is discount * 2
   view: by_region is { group_by: region; aggregate: n is count() }
}
source: via_sql is wh.sql("""SELECT id, region FROM orders""")
`,
};

const temp = writeTempPackage(FILES, { name: "shop" });
const loaded: Package[] = [];
const wh = new DuckDBConnection("wh", path.join(temp.dir, "wh.duckdb"));

const writeOrders = (select: string) =>
   wh.runSQL(`CREATE OR REPLACE TABLE orders AS ${select}`);

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   await wh.close();
   temp.cleanup();
});

function connections(): MalloyConfig {
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(
      () => new FixedConnectionMap(new Map([["wh", wh]]), "wh"),
   );
   return config;
}

async function load(inputs?: PackageLoadInputs): Promise<Package> {
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "shop",
      packagePath: temp.dir,
      connections: connections(),
      versionId: "1.0.0",
      contract: inputs?.contract,
      ...(inputs?.check === "later" && { isUnchecked: true }),
   });
   loaded.push(pkg);
   return pkg;
}

const modelDefOf = (pkg: Package) =>
   JSON.parse(JSON.stringify(pkg.getModel("orders.malloy")!.getModelDef()));

describe("a version compiled against its stored contract", () => {
   let captured: Package;
   let contract: VersionContract;

   // Each test reads the capture, so it is made before any of them runs,
   // whichever are selected.
   beforeAll(async () => {
      await writeOrders(ORDERS);
      captured = await load();
      contract = captured.getInputContract()!;
   });

   it("compiles exactly as the live compile that captured it", async () => {
      expect(contract.inputs.map((i) => i.kind).sort()).toEqual([
         "sql",
         "table",
      ]);
      const fromContract = await load({ contract });
      expect(fromContract.inputsAnswer().contract).toBeUndefined();
      expect(modelDefOf(fromContract)).toEqual(modelDefOf(captured));
      // Answered from the stored schemas (enforce), the compile is the same.
      setInputCheckModeForTests("enforce");
      try {
         expect(modelDefOf(await load({ contract }))).toEqual(
            modelDefOf(captured),
         );
      } finally {
         setInputCheckModeForTests(undefined);
      }
   });

   it("keeps a bigint as the contract captured it", () => {
      const table = contract.inputs.find((i) => i.kind === "table")!;
      expect(table.columns.find((c) => c.name === "id")?.numberKind).toBe(
         "bigint",
      );
   });

   // `refuseOnDrift` on or off: off only stops the refusals (D44).
   for (const mode of ["observe", "enforce"] as const) {
      it(`under ${mode}, never fetches: a column dropped since still compiles, and only the check reports it`, async () => {
         await writeOrders(
            "SELECT 1::BIGINT AS id, 'x' AS region, 'a' AS note",
         );
         setInputCheckModeForTests(mode);
         try {
            const fromContract = await load({ contract });
            expect(modelDefOf(fromContract)).toEqual(modelDefOf(captured));
            expect(
               fromContract.getInputFindings().map((f) => f.code),
            ).toContain("load-type-field-missing");
         } finally {
            setInputCheckModeForTests(undefined);
            await writeOrders(ORDERS);
         }
      });

      it(`under ${mode}, compiles a column retyped since at the type the contract holds`, async () => {
         await writeOrders(
            "SELECT 1::BIGINT AS id, 'x' AS region, 'none' AS discount, 'a' AS note",
         );
         setInputCheckModeForTests(mode);
         try {
            expect(modelDefOf(await load({ contract }))).toEqual(
               modelDefOf(captured),
            );
         } finally {
            setInputCheckModeForTests(undefined);
            await writeOrders(ORDERS);
         }
      });
   }

   it("refuses a contract that would put another table path in the SQL", async () => {
      try {
         for (const tablePath of ["other_table", "orders; DROP TABLE x"]) {
            const tampered = JSON.parse(
               JSON.stringify(contract),
            ) as VersionContract;
            const table = tampered.inputs.find((i) => i.kind === "table")!;
            (table.schema as { tablePath: string }).tablePath = tablePath;
            for (const mode of ["observe", "enforce"] as const) {
               setInputCheckModeForTests(mode);
               await expect(load({ contract: tampered })).rejects.toThrow(
                  /inputs\[\d\]\.schema is not the table its handle and connection name/,
               );
            }
         }
      } finally {
         setInputCheckModeForTests(undefined);
      }
   });
});
