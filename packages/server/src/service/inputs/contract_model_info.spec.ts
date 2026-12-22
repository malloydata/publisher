// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Model info through the contract-backed connection (docs/inputs.md, §8):
// what a served version describes of itself (its sources and their fields,
// a model that imports one) is read off the compile against its stored contract,
// so a warehouse change after capture does not change it.
import { MalloyConfig } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import type { Package } from "../package/package";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import type { PackageLoadInputs } from "./contract";
import { setInputCheckModeForTests } from "./binding_check";

usePackageLoadPool();

const CSV = "id,region,discount\n1,x,0.5\n";
const temp = writeTempPackage(
   {
      "data/orders.csv": CSV,
      "orders.malloy": `source: orders is duckdb.table('data/orders.csv')\n`,
      "by_region.malloy": `import "orders.malloy"
query: by_region is orders -> { group_by: region; aggregate: d is discount.sum() }
`,
   },
   { name: "shop" },
);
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
      contract: inputs?.contract,
      ...(inputs?.check === "later" && { isUnchecked: true }),
   });
   loaded.push(pkg);
   return pkg;
}

const fieldsOf = (pkg: Package) =>
   pkg
      .getModel("orders.malloy")!
      .getSourceInfos()
      ?.map((s) => ({
         name: s.name,
         fields: s.schema.fields.map((f) => f.name),
      }));

describe("model info of a version compiled against its contract", () => {
   it("is the capture's, after the warehouse changed, once the contract is enforced", async () => {
      setInputCheckModeForTests("enforce");
      try {
         const captured = await load();
         const contract = captured.getInputContract()!;
         expect(fieldsOf(captured)).toEqual([
            { name: "orders", fields: ["id", "region", "discount"] },
         ]);
         // A column added and one dropped after capture.
         fs.writeFileSync(
            path.join(temp.dir, "data/orders.csv"),
            "id,region,added\n1,x,7\n",
         );
         const served = await load({ contract });
         expect(fieldsOf(served)).toEqual(fieldsOf(captured));
         // An importing model compiles through the same connection: its
         // query still reads the column the warehouse dropped.
         const importer = served.getModel("by_region.malloy")!;
         expect(importer.getCompilationError()).toBeUndefined();
      } finally {
         setInputCheckModeForTests(undefined);
         fs.writeFileSync(path.join(temp.dir, "data/orders.csv"), CSV);
      }
   });
});
