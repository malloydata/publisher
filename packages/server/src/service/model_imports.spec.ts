import { DuckDBConnection } from "@malloydata/db-duckdb";
import { Connection } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   loadTempPackage,
   usePackageLoadPool,
} from "../test_helpers/temp_package";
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
   write(
      "sub dir/mid.malloy",
      `import "../base.malloy"\nsource: mid is base extend { dimension: y is x + 1 }\n`,
   );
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
      expect(await importsOf("sub dir/mid.malloy")).toEqual(["base.malloy"]);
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
         "sub dir/mid.malloy": `import "../base.malloy"\nsource: mid is base extend { dimension: y is x + 1 }\n`,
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
         expect(await importsOf("sub dir/mid.malloy")).toEqual(["base.malloy"]);
      } finally {
         await loaded.cleanup();
      }
   });
});
