// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The contract-backed connection (docs/inputs.md, §8): a published version
// with a stored contract compiles against it, never a live schema fetch, and
// compiles exactly as it did live when the contract was captured.
import { MalloyConfig } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { packageFromFolder } from "../package/load_package";
import type { Package } from "../package/package";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import type { PackageLoadInputs, VersionContract } from "./contract";
import { setInputCheckModeForTests } from "./binding_check";

usePackageLoadPool();

const CSV = "id,region,discount,note\n1,x,0.5,a\n9007199254740993,y,1.5,b\n";
const FILES = {
   "data/orders.csv": CSV,
   "orders.malloy": `source: orders is duckdb.table('data/orders.csv') extend {
   dimension: discounted is discount * 2
   view: by_region is { group_by: region; aggregate: n is count() }
}
source: via_sql is duckdb.sql("""SELECT id, region FROM 'data/orders.csv'""")
`,
};

const temp = writeTempPackage(FILES, { name: "shop" });
const loaded: Package[] = [];

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   temp.cleanup();
});

async function load(inputs?: PackageLoadInputs): Promise<Package> {
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "shop",
      packagePath: temp.dir,
      connections: new MalloyConfig({ connections: {} }),
      versionId: "1.0.0",
      ...(inputs ? { inputs } : {}),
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
      captured = await load();
      contract = captured.getInputContract()!;
   });

   it("compiles exactly as the live compile that captured it", async () => {
      expect(contract.inputs.map((i) => i.kind).sort()).toEqual([
         "sql",
         "table",
      ]);
      const fromContract = await load({ contract });
      expect(fromContract.capturedInputContract()).toBe(false);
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
         fs.writeFileSync(
            path.join(temp.dir, "data/orders.csv"),
            "id,region,note\n1,x,a\n",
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
            fs.writeFileSync(path.join(temp.dir, "data/orders.csv"), CSV);
         }
      });

      it(`under ${mode}, compiles a column retyped since at the type the contract holds`, async () => {
         fs.writeFileSync(
            path.join(temp.dir, "data/orders.csv"),
            "id,region,discount,note\n1,x,none,a\n",
         );
         setInputCheckModeForTests(mode);
         try {
            expect(modelDefOf(await load({ contract }))).toEqual(
               modelDefOf(captured),
            );
         } finally {
            setInputCheckModeForTests(undefined);
            fs.writeFileSync(path.join(temp.dir, "data/orders.csv"), CSV);
         }
      });
   }

   it("refuses a contract that would put another table path in the SQL", async () => {
      try {
         for (const tablePath of [
            "other_table",
            "data/orders.csv; DROP TABLE x",
         ]) {
            const tampered = JSON.parse(
               JSON.stringify(contract),
            ) as VersionContract;
            const table = tampered.inputs.find((i) => i.kind === "table")!;
            (table.schema as { tablePath: string }).tablePath = tablePath;
            for (const mode of ["observe", "enforce"] as const) {
               setInputCheckModeForTests(mode);
               await expect(load({ contract: tampered })).rejects.toThrow(
                  /is not the table asked for; it is refused/,
               );
            }
         }
      } finally {
         setInputCheckModeForTests(undefined);
      }
   });
});
