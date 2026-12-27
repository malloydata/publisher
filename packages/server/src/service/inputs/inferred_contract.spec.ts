// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A published version's inferred contract (docs/inputs.md, §2), captured by
// the load that compiles it through the production package-load worker.
import {
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import type { Package } from "../package/package";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import { testFileURL } from "../../test_helpers/test_file_url";
import { contractsMalloyText, type VersionContract } from "./contract";

usePackageLoadPool();

const FILES = {
   "index.malloy": `import "orders.malloy"\nexport { orders }\n`,
   "orders.malloy": `source: customers is lake.table('customers')
source: orders is lake.table('orders') extend {
   accept: id, amount, cid
   join_one: c is customers on cid = c.id
}
source: audit is lake.table('audit') extend {
   view: by_who is { group_by: who }
}
`,
};

// A connection of the environment's, not the package's own `duckdb`, on a
// database of its own: DuckDB connections share an instance per path, so
// another spec's `:memory:` tables would collide with these.
let duckdb: DuckDBConnection;
let lakeDir: string;
const malloyConfig = new MalloyConfig({ connections: {} });
const temp = writeTempPackage(FILES, { name: "shop" });
const loaded: Package[] = [];

beforeAll(async () => {
   lakeDir = fs.mkdtempSync(path.join(os.tmpdir(), "inferred-contract-"));
   duckdb = new DuckDBConnection("lake", path.join(lakeDir, "lake.duckdb"));
   malloyConfig.wrapConnections(
      () => new FixedConnectionMap(new Map([["lake", duckdb]]), "lake"),
   );
   await duckdb.runSQL(
      "CREATE TABLE orders AS SELECT 1::BIGINT AS id, 2.5::DECIMAL(18,2) AS amount, 1 AS cid, 'x' AS note",
   );
   await duckdb.runSQL(
      "CREATE TABLE customers AS SELECT 1 AS id, 'a' AS name, '{}'::JSON AS prefs",
   );
   await duckdb.runSQL("CREATE TABLE audit AS SELECT 'k' AS who, now() AS at");
});

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   await duckdb.close();
   fs.rmSync(lakeDir, { recursive: true, force: true });
   temp.cleanup();
});

async function load(versionId?: string): Promise<Package> {
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "shop",
      packagePath: temp.dir,
      connections: malloyConfig,
      ...(versionId !== undefined ? { versionId } : {}),
   });
   loaded.push(pkg);
   return pkg;
}

const byHandle = (c: VersionContract) =>
   Object.fromEntries(
      c.inputs.map((i) => [i.handle, i.columns.map((col) => col.name)]),
   );

describe("a published version's inferred contract", () => {
   it("covers what the version depends on, and no more", async () => {
      const contract = (await load("1.0.0")).getInputContract();
      expect(contract).toBeDefined();
      // Each input once: byHandle below would fold a repeated handle.
      expect(contract!.inputs.map((i) => i.handle).sort()).toEqual([
         "audit",
         "customers",
         "orders",
      ]);
      expect(byHandle(contract!)).toEqual({
         // The surface after accept: (note is not on it).
         orders: ["id", "amount", "cid"],
         // Joined from a surfaced source: every field a caller may name.
         customers: ["id", "name", "prefs"],
         // Not exported, and watched whole: a model still holds every column.
         audit: ["who", "at"],
      });
   });

   it("keeps number kinds and native types", async () => {
      const contract = (await load("1.0.1")).getInputContract()!;
      const orders = contract.inputs.find((i) => i.handle === "orders")!;
      expect(orders.origin).toBe("inferred");
      expect(orders.columns).toEqual([
         {
            name: "id",
            type: "number",
            numberKind: "bigint",
            nativeType: "BIGINT",
         },
         {
            name: "amount",
            type: "number",
            numberKind: "float",
            nativeType: "DECIMAL(18,2)",
         },
         {
            name: "cid",
            type: "number",
            numberKind: "integer",
            nativeType: "INTEGER",
         },
      ]);
      // The machine form keeps the schema Malloy compiled against.
      expect((orders.schema as { tablePath: string }).tablePath).toBe("orders");
   });

   it("answers inferredContracts and inputs on the publish answer", async () => {
      const answer = (await load("1.0.2")).inputsAnswer();
      expect(answer.inferredContracts?.map((c) => c.handle).sort()).toEqual([
         "audit",
         "customers",
         "orders",
      ]);
      const row: object | undefined = answer.inputs?.find(
         (r) => r.handle === "orders",
      );
      expect(row).toEqual({
         connectionName: "lake",
         handle: "orders",
         kind: "table",
         relation: "orders",
         provider: "runtime-default",
         reason: "runtime-default",
         contractOrigin: "inferred",
         state: "bound",
         verdict: "bound",
         findings: [],
         checkedAt: expect.any(String),
         overdue: false,
      });
   });

   it("is not captured for a package that is not a published version", async () => {
      const pkg = await load();
      expect(pkg.getInputContract()).toBeUndefined();
      expect(pkg.inputsAnswer()).toEqual({});
   });

   it("writes a contracts.malloy that compiles, with comments where the text loses a type", async () => {
      const contract = (await load("1.0.3")).getInputContract()!;
      const text = contractsMalloyText(contract);
      expect(text).toContain("  id :: number,  // BIGINT");
      expect(text).toContain("  amount :: number,  // DECIMAL(18,2)");
      expect(text).toContain("  prefs :: 'JSON'");
      const root = testFileURL("contracts") + "/";
      const runtime = new Runtime({
         urlReader: new InMemoryURLReader(
            new Map([[`${root}contracts.malloy`, text]]),
         ),
         connections: new FixedConnectionMap(new Map(), "lake"),
      });
      const model = await runtime
         .loadModel(new URL(`${root}contracts.malloy`))
         .getModel();
      expect(model.problems.filter((p) => p.severity === "error")).toEqual([]);
   });

   it("keeps a line break in a column's name or native type inside its comment", () => {
      const contract: VersionContract = {
         formatVersion: 1,
         capturedAt: "2026-12-11T00:00:00.000Z",
         inputs: [
            {
               connectionName: "lake",
               handle: "t",
               kind: "table",
               origin: "inferred",
               columns: [
                  {
                     name: "n",
                     type: "number",
                     nativeType: "INT\nsource: x is lake.table('y')",
                  },
                  { name: "a\nb", type: "sql native" },
               ],
            },
         ],
      } as VersionContract;
      const text = contractsMalloyText(contract);
      expect(text).toContain("// INT\\nsource: x is lake.table('y')");
      expect(text).toContain("// a\\nb: sql native has no type: text");
      expect(text.split("\n").some((l) => l.startsWith("source:"))).toBe(false);
   });

   it("covers every column a build stores, in a source the package does not export", async () => {
      const curated = writeTempPackage(
         {
            "index.malloy": `import "built.malloy"\nexport { by_id }\n`,
            "built.malloy": `#(materialize)
source: base is lake.table('orders') extend {
   accept: id, amount, cid, note
}
source: by_id is base -> { group_by: id; aggregate: total is amount.sum() }
`,
         },
         { name: "built" },
      );
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "built",
            packagePath: curated.dir,
            connections: malloyConfig,
            versionId: "1.0.0",
         });
         loaded.push(pkg);
         const orders = pkg
            .getInputContract()!
            .inputs.find((i) => i.handle === "orders")!;
         // The build of `base` stores all four, though only id and amount
         // are read by what the package exports.
         expect(orders.columns.map((c) => c.name)).toEqual([
            "id",
            "amount",
            "cid",
            "note",
         ]);
      } finally {
         curated.cleanup();
      }
   });
});
