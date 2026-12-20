import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   loadTempPackage,
   usePackageLoadPool,
} from "../../test_helpers/temp_package";
import { Model } from "./model";

/**
 * The model GET's `imports`: the files a model imports directly, as
 * package-relative paths, never the server's own paths.
 */

let dir: string;
let duckdb: DuckDBConnection;
const connections = (): Map<string, Connection> =>
   new Map<string, Connection>([["duckdb", duckdb]]);

const write = (rel: string, text: string) => {
   fs.mkdirSync(path.dirname(path.join(dir, rel)), { recursive: true });
   fs.writeFileSync(path.join(dir, rel), text);
};

const importsOf = async (file: string) => {
   const model = await Model.create("pkg", dir, file, connections());
   return ((await model.getModel()) as { imports?: string[] }).imports;
};

beforeAll(() => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "model-imports-"));
   duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
   write("base.malloy", `source: base is duckdb.sql("select 1 as x")\n`);
   // Only mid imports leaf, so a walk of the whole import closure would
   // list it under top too: the tests below check it does not.
   write("leaf.malloy", `source: leaf is duckdb.sql("select 3 as z")\n`);
   write(
      "sub dir/mid.malloy",
      `import "../base.malloy"\nimport "../leaf.malloy"\nsource: mid is base extend { dimension: y is x + 1 }\n`,
   );
   write(
      "pair.malloy",
      `source: a is duckdb.sql("select 1 as x")\nsource: b is duckdb.sql("select 2 as x")\n`,
   );
   // One file, imported twice: two selective imports, two spellings.
   write(
      "twice.malloy",
      `import { a } from "pair.malloy"\nimport { b } from "./pair.malloy"\nsource: t is a\n`,
   );
   // A folder whose name starts with two dots is inside the package.
   write(
      "..shared/base.malloy",
      `source: shared is duckdb.sql("select 1 as x")\n`,
   );
   write("dots.malloy", `import "..shared/base.malloy"\nsource: d is shared\n`);
   write(
      "top.malloy",
      `import "base.malloy"\nimport "sub dir/mid.malloy"\nsource: top is mid\n`,
   );
});

afterAll(async () => {
   await duckdb.close();
   fs.rmSync(dir, { recursive: true, force: true });
});

describe("the model GET's imports", () => {
   it("lists each file imported directly, package-relative, in import order", async () => {
      expect(await importsOf("top.malloy")).toEqual([
         "base.malloy",
         "sub dir/mid.malloy",
      ]);
   });

   it("names an import from a nested file from the package root, not from that file", async () => {
      expect(await importsOf("sub dir/mid.malloy")).toEqual([
         "base.malloy",
         "leaf.malloy",
      ]);
   });

   it("lists only direct imports: a file a file it imports imports is not listed", async () => {
      expect(await importsOf("top.malloy")).not.toContain("leaf.malloy");
   });

   it("lists a file imported twice once", async () => {
      expect(await importsOf("twice.malloy")).toEqual(["pair.malloy"]);
   });

   it("keeps a folder whose name starts with two dots", async () => {
      expect(await importsOf("dots.malloy")).toEqual(["..shared/base.malloy"]);
   });

   it("is empty for a model that imports nothing", async () => {
      expect(await importsOf("base.malloy")).toEqual([]);
   });
});

describe("the model GET's imports on a package loaded through the worker", () => {
   usePackageLoadPool();

   it("lists the same paths as a model created in place", async () => {
      const loaded = await loadTempPackage({
         "base.malloy": `source: base is duckdb.sql("select 1 as x")\n`,
         "leaf.malloy": `source: leaf is duckdb.sql("select 3 as z")\n`,
         "sub dir/mid.malloy": `import "../base.malloy"\nimport "../leaf.malloy"\nsource: mid is base extend { dimension: y is x + 1 }\n`,
         "top.malloy": `import "base.malloy"\nimport "sub dir/mid.malloy"\nsource: top is mid\n`,
      });
      try {
         const importsOf = async (file: string) =>
            (
               (await loaded.pkg.getModel(file)!.getModel()) as {
                  imports?: string[];
               }
            ).imports;
         expect(await importsOf("top.malloy")).toEqual([
            "base.malloy",
            "sub dir/mid.malloy",
         ]);
         expect(await importsOf("sub dir/mid.malloy")).toEqual([
            "base.malloy",
            "leaf.malloy",
         ]);
      } finally {
         await loaded.cleanup();
      }
   });
});
