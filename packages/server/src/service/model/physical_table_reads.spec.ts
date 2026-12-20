// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `physical-table-read-by-name`: a model's read of a table Publisher wrote,
 * a stored table or an extract, by the physical name Publisher gave it, in a
 * `.table()` path, a `.sql()` source or a raw SQL expression. Nothing else
 * is one.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import {
   loadTempPackage,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import { Environment } from "../environment/environment";
import { parsePackageName } from "../core/identity";
import type { Model } from "../package/model";
import type { Package } from "../package/package";
import * as readsModule from "./physical_table_reads";
import {
   isPublisherTableName,
   physicalTableReadMessage,
   physicalTableReads,
} from "./physical_table_reads";

const STORED = "sales__m__orders__p0123abcd";
const EXTRACT = "orders__x0123456789abcdef__g3";

let connection: DuckDBConnection;
let runtime: Runtime;
let workingDirectory: string;

beforeAll(async () => {
   // db-duckdb shares one `:memory:` instance per working directory across
   // the process, so a directory of this file's own keeps its tables apart.
   workingDirectory = await fs.mkdtemp(path.join(os.tmpdir(), "physical-wh-"));
   connection = new DuckDBConnection({
      name: "wh",
      databasePath: ":memory:",
      workingDirectory,
   });
   for (const table of [STORED, EXTRACT, "orders"]) {
      await connection.runSQL(`CREATE TABLE ${table} AS SELECT 1 AS n`);
   }
   runtime = new Runtime({
      urlReader: { readURL: async () => "" },
      connections: new FixedConnectionMap(new Map([["wh", connection]]), "wh"),
   });
});

afterAll(async () => {
   await connection?.close();
   await fs.rm(workingDirectory, { recursive: true, force: true });
});

async function readsOf(text: string) {
   const modelDef = (await runtime.loadModel(text).getModel())._modelDef;
   return physicalTableReads(modelDef);
}

describe("physical-table-read-by-name", () => {
   it("tells Publisher's table names from an author's", () => {
      for (const name of [
         STORED,
         EXTRACT,
         "orders__x0123456789abcdef",
         "orders__xrefused",
         "sales__m__orders__v1_0_0__p0123abcd",
         // A rollup's name= prefix, and a legacy version's own table.
         "orders_daily__p6791ff15",
         "orders__v1_0_0_6791ff15",
         "sales__m__orders__g12__0123456789ab",
      ]) {
         expect([name, isPublisherTableName(name)]).toEqual([name, true]);
      }
      for (const name of [
         "orders",
         "tax__xfee",
         "orders__p12",
         "o__g1",
         "events__p20231231",
         "events__v2_20231231",
         "a__b__v2_20231231",
      ]) {
         expect([name, isPublisherTableName(name)]).toEqual([name, false]);
      }
      // A reserved suffix whose hash is all digits counts only when known.
      const known = new Set(["orders_daily__p12345678"]);
      expect(isPublisherTableName("orders_daily__p12345678", known)).toBe(true);
      expect(isPublisherTableName("orders_daily__p12345678")).toBe(false);
      expect(isPublisherTableName("events__v2_20231231", known)).toBe(false);
   });

   it("finds a stored table and an extract read by name, in every form", async () => {
      const reads = await readsOf(`##! experimental.sql_functions
source: stored is wh.table('${STORED}')
source: extracted is wh.sql("SELECT n FROM ${EXTRACT}")
source: plain is wh.table('orders') extend {
  dimension: other is sql_number("(SELECT max(n) FROM ${STORED})")
}
`);
      expect(reads).toEqual([
         { connection: "wh", table: STORED, what: "A .table() source" },
         { connection: "wh", table: EXTRACT, what: "A .sql() source" },
         { connection: "wh", table: STORED, what: "A raw SQL expression" },
      ]);
      expect(physicalTableReadMessage(reads[0])).toBe(
         `A .table() source on 'wh' reads ${STORED} by its physical name, a table Publisher wrote (a stored table or an extract). The read is allowed, but the name is not stable: a rebuild writes a new table under a new name, and reclaiming drops the old one. Read it through the model that declares it.`,
      );
   });

   it("finds nothing in a model that reads only an author's tables", async () => {
      expect(await readsOf("source: plain is wh.table('orders')")).toEqual([]);
   });

   it("is a package warning, and the package loads", async () => {
      const root = await fs.mkdtemp(path.join(os.tmpdir(), "physical-read-"));
      try {
         const envPath = path.join(root, "env");
         writePackageFiles(
            path.join(envPath, "pkg"),
            {
               "model.malloy": `source: s is duckdb.sql("""WITH ${STORED} AS (SELECT 1 AS n) SELECT n FROM ${STORED}""")\n`,
            },
            { manifest: { name: "pkg", description: "fixture" } },
         );
         const env = await Environment.create("testEnv", envPath, []);
         await env.addPackage("pkg");
         const pkg = await env.getPackage(parsePackageName("pkg"), false);
         expect(
            pkg
               .getPackageMetadata()
               .warnings?.filter(
                  (w) => w.code === "physical-table-read-by-name",
               ),
         ).toEqual([
            {
               model: "model.malloy",
               subject: STORED,
               code: "physical-table-read-by-name",
               codes: ["physical-table-read-by-name"],
               severity: "warn",
               message: physicalTableReadMessage({
                  connection: "duckdb",
                  table: STORED,
                  what: "A .sql() source",
               }),
            },
         ]);
      } finally {
         await fs.rm(root, { recursive: true, force: true });
      }
   });
});

/** The package's physical-table-read-by-name warnings. */
function readWarnings(pkg: Package) {
   return pkg
      .getPackageMetadata()
      .warnings?.filter((w) => w.code === "physical-table-read-by-name");
}

/** The package's models, by path. */
function modelsOf(pkg: Package): Map<string, Model> {
   return (pkg as unknown as { models: Map<string, Model> }).models;
}

/**
 * The warnings as the main thread made them before the load worker found the
 * reads: each model's reads walked from its own IR on this thread.
 */
function mainThreadWarnings(pkg: Package) {
   for (const model of modelsOf(pkg).values()) {
      (model as unknown as { physicalReads?: unknown }).physicalReads =
         readsModule.physicalTableReads(model.getModelDef() ?? {});
   }
   return readWarnings(pkg);
}

describe("the load worker's physical table reads", () => {
   const SQL_FUNCTIONS = "##! experimental.sql_functions\n";
   const withStored = `duckdb.sql("""WITH ${STORED} AS (SELECT 1 AS n) SELECT n FROM ${STORED}""")`;
   const withExtract = `dimension: other is sql_number("(SELECT 1 AS ${EXTRACT})")`;
   // Each package's files, and its warnings' [model, subject]: a read an
   // imported model makes is reported once, on the first model to make it.
   const PACKAGES: [string, Record<string, string>, string[][]][] = [
      [
         "Publisher's physical names",
         {
            "a.malloy": `${SQL_FUNCTIONS}source: s is ${withStored} extend {\n  ${withExtract}\n}\n`,
         },
         [
            ["a.malloy", STORED],
            ["a.malloy", EXTRACT],
         ],
      ],
      [
         "an author's names only",
         { "a.malloy": `source: s is duckdb.sql("SELECT 1 AS orders__p12")\n` },
         [],
      ],
      [
         "an imported model",
         {
            "b.malloy": `source: base is ${withStored}\n`,
            "a.malloy": `${SQL_FUNCTIONS}import "b.malloy"\nsource: s is base extend {\n  ${withExtract}\n}\n`,
         },
         [
            ["a.malloy", STORED],
            ["a.malloy", EXTRACT],
         ],
      ],
   ];

   it.each(PACKAGES)(
      "%s: the same warnings as the main thread's walk, which a load and a reload never make",
      async (_name, files, expected) => {
         const spy = spyOn(readsModule, "physicalTableReads");
         const loaded = await loadTempPackage(files);
         try {
            const fromWorker = readWarnings(loaded.pkg);
            await loaded.pkg.reloadAllModels({});
            const afterReload = readWarnings(loaded.pkg);
            expect(spy).not.toHaveBeenCalled();
            spy.mockRestore();
            const fromMain = mainThreadWarnings(loaded.pkg);
            expect(fromWorker).toEqual(fromMain);
            expect(afterReload).toEqual(fromMain);
            expect(JSON.stringify(fromWorker)).toBe(JSON.stringify(fromMain));
            expect((fromMain ?? []).map((w) => [w.model, w.subject])).toEqual(
               expected,
            );
         } finally {
            spy.mockRestore();
            await loaded.cleanup();
         }
      },
      60_000,
   );
});
