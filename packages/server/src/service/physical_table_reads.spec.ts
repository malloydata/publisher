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
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { writePackageFiles } from "../test_helpers/temp_package";
import { Environment } from "./environment";
import { parsePackageName } from "./identity";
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
