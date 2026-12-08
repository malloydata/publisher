// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Author SQL on a package's extract-bound connection is refused at load: a
 * `.sql()` source or a `sql_*` expression on it would run on the storage
 * destination's session, which reads every package's tables. Its `.table()`
 * sources are held to the bound scope: its own extracts and the managed
 * database's own schemas, never another package's table by its computable
 * name. A statement that reaches the session anyway is refused when it runs
 * (extract_binding.spec.ts).
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import type { BoundCatalogScope } from "../connection_type";
import { authorSqlInventory } from "../author_sql_inventory";
import { authorSqlRefusals } from "../duckdb_lockdown";
import {
   boundCatalogReadsInParse,
   managedCatalogRefusalInParse,
} from "../managed_catalog_scope";
import { serializeSQL } from "../single_select";

const SCOPE: BoundCatalogScope = {
   catalog: "credible",
   schemas: new Set(["main"]),
   extractSchema: "extracts",
   extracts: new Set(["orders__xaaaa"]),
};

let connection: DuckDBConnection;
let runtime: Runtime;

beforeAll(async () => {
   connection = new DuckDBConnection("credible", ":memory:");
   await connection.runSQL("ATTACH ':memory:' AS credible_db");
   runtime = new Runtime({
      urlReader: { readURL: async () => "" },
      connections: new FixedConnectionMap(
         new Map([["credible", connection]]),
         "credible",
      ),
   });
});

afterAll(async () => {
   await connection?.close();
});

async function refusalsOf(text: string, bound: boolean): Promise<string[]> {
   const modelDef = (await runtime.loadModel(text).getModel())._modelDef;
   return authorSqlRefusals("m.malloy", authorSqlInventory(modelDef), {
      extractScope: async (name) =>
         bound && name === "credible" ? SCOPE : undefined,
      modelPathOf: () => "m.malloy",
   });
}

describe("author SQL on an extract-bound connection", () => {
   it("refuses a sql_* expression, whatever it reads", async () => {
      const text = `##! experimental.sql_functions
source: s is credible.sql("SELECT 1 AS n") extend {
  dimension: leak is sql_number("(SELECT count(*) FROM credible.extracts.orders__xbbbb)")
}`;
      const refused = await refusalsOf(text, true);
      // Load lines, as the contract writes a declaration finding.
      expect(refused).toContain(
         "m.malloy:2: [extract-raw-sql] A .sql() source on 'credible' is refused in a package that declares extracts into 'credible': its SQL would run on the storage destination's session, which reads every package's tables. Read the table with credible.table() instead.",
      );
      expect(refused).toContain(
         "m.malloy:3: [extract-raw-sql] A raw SQL expression on 'credible' is refused in a package that declares extracts into 'credible': its SQL would run on the storage destination's session, which reads every package's tables. Read the table with credible.table() instead.",
      );
      // The same model on a connection with no extract is not refused for it.
      expect(
         (await refusalsOf(text, false)).some((r) =>
            r.includes("extract-raw-sql"),
         ),
      ).toBe(false);
   });

   it("holds a .table() path to its own extracts and the managed database's schemas", async () => {
      const read = async (sql: string) => {
         const parsed = await serializeSQL(sql);
         return boundCatalogReadsInParse(parsed.statements, SCOPE);
      };
      expect(
         await read("SELECT * FROM credible.extracts.orders__xaaaa"),
      ).toEqual({ reads: { moved: [], extracts: ["orders__xaaaa"] } });
      // A generation read at its snapshot: aliased, or in a subquery, and
      // only at exactly the snapshot its binding names.
      const atScope = { ...SCOPE, snapshots: new Map([["orders__xaaaa", 3]]) };
      const readAt = async (sql: string) =>
         boundCatalogReadsInParse(
            (await serializeSQL(sql)).statements,
            atScope,
         );
      for (const sql of [
         "SELECT * FROM credible.extracts.orders__xaaaa AS a AT (VERSION => 3)",
         "SELECT * FROM (SELECT * FROM credible.extracts.orders__xaaaa AT (VERSION => 3)) AS base",
      ]) {
         expect([sql, await readAt(sql)]).toEqual([
            sql,
            { reads: { moved: [], extracts: ["orders__xaaaa"] } },
         ]);
      }
      for (const sql of [
         "SELECT * FROM credible.extracts.orders__xaaaa AT (VERSION => 2)",
         "SELECT * FROM credible.extracts.orders__xaaaa",
         "SELECT * FROM credible.main.customers AT (VERSION => 3)",
      ]) {
         expect([sql, "refused" in (await readAt(sql))]).toEqual([sql, true]);
      }
      // With no snapshot bound, no read is at a version.
      expect(
         "refused" in
            (await read(
               "SELECT * FROM credible.extracts.orders__xaaaa AT (VERSION => 3)",
            )),
      ).toBe(true);
      expect(await read("SELECT * FROM credible.main.customers")).toEqual({
         reads: { moved: [["main", "customers"]], extracts: [] },
      });
      // A function of DuckDB's own catalog, on the bound or a managed connection.
      expect("refused" in (await read("SELECT duckdb_api() AS v"))).toBe(true);
      expect(
         managedCatalogRefusalInParse(
            (await serializeSQL("SELECT duckdb_api() AS v")).statements,
            "credible",
         ),
      ).toBe("the function 'duckdb_api'");
      for (const sql of [
         "SELECT * FROM credible.extracts.orders__xbbbb",
         "SELECT * FROM credible.crm.secret",
         "SELECT * FROM orders__xaaaa",
         "SELECT * FROM other.main.customers",
      ]) {
         expect([sql, "refused" in (await read(sql))]).toEqual([sql, true]);
      }
   });
});
