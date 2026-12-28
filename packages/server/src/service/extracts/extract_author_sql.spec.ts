// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Author SQL on a package's extract-bound connection is not refused at load
 * for being on it: a `.sql()` source is moved and held to the bound scope as
 * it compiles, and a `sql_*` expression as each statement runs
 * (extract_binding.spec.ts). Its `.table()` sources are held to the bound
 * scope at load. The bound scope is what the managed connection reads plus
 * the extract schema: its own extracts at their bound snapshot, and no other
 * table there (extract-read-out-of-scope). On a managed
 * connection no package extracts into, model text reads no destination's
 * schema and no table at a version. The moved text keeps everything but its
 * tables' paths.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, Runtime } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import type { components } from "../../api";
import type { BoundCatalogScope } from "../connections/connection_type";
import { withExtractSchemas } from "../connections/destination_overlap";

type ApiConnection = components["schemas"]["Connection"];
import { authorSqlInventory } from "../model/author_sql_inventory";
import { authorSqlRefusals } from "../duckdb/duckdb_lockdown";
import {
   boundCatalogReadsInParse,
   managedCatalogRefusal,
   extractReadOutOfScopeMessage,
   managedTextFact,
   managedTextRefusal,
   moveTableReferences,
} from "../connections/managed_catalog_scope";
import { serializeSQL } from "../duckdb/single_select";

const SCOPE: BoundCatalogScope = {
   catalog: "credible",
   schemas: new Set(["main"]),
   extractSchema: "extracts",
   extracts: new Set(["orders__xaaaa"]),
};

let connection: DuckDBConnection;
let runtime: Runtime;

// db-duckdb shares one `:memory:` instance per working directory across the
// process, so a directory of this file's own keeps what it creates apart.
const workingDirectory = fs.mkdtempSync(
   path.join(os.tmpdir(), "extract-author-sql-"),
);

function session(name: string): DuckDBConnection {
   return new DuckDBConnection({
      name,
      databasePath: ":memory:",
      workingDirectory,
   });
}

beforeAll(async () => {
   connection = session("credible");
   await connection.runSQL("ATTACH ':memory:' AS credible_db");
   await connection.runSQL("CREATE SCHEMA extracts");
   await connection.runSQL(
      "CREATE TABLE extracts.orders__xbbbb__g1 AS SELECT 'B-ROWS' AS name",
   );
   await connection.runSQL(
      "CREATE TABLE main.customers AS SELECT 'Acme' AS name",
   );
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
   fs.rmSync(workingDirectory, { recursive: true, force: true });
});

async function refusalsOf(text: string, bound: boolean): Promise<string[]> {
   const modelDef = (await runtime.loadModel(text).getModel())._modelDef;
   return authorSqlRefusals("m.malloy", authorSqlInventory(modelDef), {
      extractScope: async (name) =>
         bound && name === "credible" ? SCOPE : undefined,
   });
}

/** Load refusals of `text` on `credible` as a managed connection no package extracts into, over a destination writing `extracts`. */
async function managedRefusalsOf(text: string): Promise<string[]> {
   const modelDef = (await runtime.loadModel(text).getModel())._modelDef;
   return authorSqlRefusals("m.malloy", authorSqlInventory(modelDef), {
      managedSchemas: async () => new Set(["main", "extracts"]),
      publisherSchemas: async () => new Set(["extracts"]),
   });
}

describe("model text on a managed connection no package extracts into (K-5)", () => {
   it("refuses a .table(), .sql() or sql_* read of a destination's schema at load", async () => {
      for (const text of [
         "source: s is credible.table('extracts.orders__xbbbb__g1')",
         'source: s is credible.sql("SELECT * FROM extracts.orders__xbbbb__g1")',
         `##! experimental.sql_functions
source: s is credible.table('main.customers') extend {
  dimension: theirs is sql_string("(SELECT max(name) FROM extracts.orders__xbbbb__g1)")
}`,
      ]) {
         const refusals = await managedRefusalsOf(text);
         expect([text, refusals.length]).toEqual([text, 1]);
         expect(refusals[0]).toContain("extract-read-out-of-scope:");
      }
      // Its own catalog's tables still read.
      expect(
         await managedRefusalsOf(
            "source: s is credible.table('main.customers')",
         ),
      ).toEqual([]);
   });

   it("keeps a qualified main read loading while a destination builds into main on the catalog (0.25.1)", async () => {
      // The managed connection's extract schemas, as the environment derives
      // them, with a destination that sets no destinationSchema.
      const catalog = {
         postgresConnection: { host: "pg", databaseName: "cat" },
         metadataSchema: "lake",
      };
      const [managed] = withExtractSchemas(
         [
            {
               name: "credible",
               type: "ducklake",
               managed: true,
               ducklakeConnection: { catalog },
            } as ApiConnection,
         ],
         [
            {
               name: "dest",
               type: "ducklake",
               ducklakeConnection: {
                  catalog,
                  storage: { bucketUrl: "s3://bucket/lake" },
               },
            } as ApiConnection,
         ],
      );
      const publisher = new Set(
         (managed as { extractSchemas?: string[] }).extractSchemas ?? [],
      );
      for (const text of [
         "source: s is credible.table('main.customers')",
         'source: s is credible.sql("SELECT * FROM main.customers")',
      ]) {
         const modelDef = (await runtime.loadModel(text).getModel())._modelDef;
         expect([
            text,
            await authorSqlRefusals("m.malloy", authorSqlInventory(modelDef), {
               managedSchemas: async () => new Set(["main"]),
               publisherSchemas: async () => publisher,
            }),
         ]).toEqual([text, []]);
      }
      // Named with its catalog too, as the managed connection compiles it.
      const catalogNamed = await managedTextFact(
         "credible",
         "A .table() source",
         "SELECT * FROM credible.main.customers",
      );
      expect(
         managedTextRefusal(catalogNamed, {
            schemas: new Set(["main"]),
            publisherSchemas: publisher,
         }),
      ).toBeUndefined();
   });

   it("refuses a destination's table, and any table at a version, in a statement's parse", async () => {
      const outOf = async (sql: string) =>
         managedTextRefusal(
            await managedTextFact("credible", "A .sql() source", sql),
            {
               schemas: new Set(["main", "extracts"]),
               publisherSchemas: new Set(["extracts"]),
            },
         );
      const refusal = (named: string) =>
         extractReadOutOfScopeMessage("A .sql() source", "credible", named);
      expect(await outOf("SELECT * FROM extracts.t")).toBe(
         refusal("'extracts.t'"),
      );
      expect(await outOf("SELECT * FROM credible.extracts.t")).toBe(
         refusal("'credible.extracts.t'"),
      );
      expect(
         await outOf("WITH x AS (SELECT * FROM extracts.t) SELECT * FROM x"),
      ).toBe(refusal("'extracts.t'"));
      expect(
         await outOf("SELECT * FROM main.customers AT (VERSION => 3)"),
      ).toBe(refusal("'main.customers' at another version"));
      expect(await outOf("SELECT * FROM main.customers")).toBeUndefined();
      expect(await outOf("SELECT * FROM customers")).toBeUndefined();
   });
});

describe("a .table() of the extract schema on an extract-bound connection, at load (K-5)", () => {
   const refusals = async (scope: BoundCatalogScope) => {
      const modelDef = (
         await runtime
            .loadModel(
               "source: s is credible.table('extracts.orders__xbbbb__g1')",
            )
            .getModel()
      )._modelDef;
      const inventory = authorSqlInventory(modelDef);
      // As the bound connection compiles it: named in full.
      inventory.byConnection = inventory.byConnection.map((entry) => ({
         ...entry,
         sql: "SELECT * FROM credible.extracts.orders__xbbbb__g1",
      }));
      return authorSqlRefusals("m.malloy", inventory, {
         extractScope: async () => scope,
      });
   };

   it("is refused (extract-read-out-of-scope)", async () => {
      const refused = await refusals(SCOPE);
      expect(refused.length).toBe(1);
      expect(refused[0]).toContain("extract-read-out-of-scope:");
   });
});

describe("author SQL on an extract-bound connection", () => {
   it("does not refuse a .sql() source or a sql_* expression at load", async () => {
      const text = `##! experimental.sql_functions
source: s is credible.sql("SELECT 1 AS n") extend {
  dimension: other is sql_number("(SELECT count(*) FROM credible.extracts.orders__xbbbb)")
}`;
      expect(await refusalsOf(text, true)).toEqual([]);
   });

   it("moves each table a .sql() source names, and keeps the rest of its text", async () => {
      const place = (parts: string[]) =>
         parts.join(".") === "secret.t"
            ? { refused: "'secret.t'" }
            : { to: `dest.main.${parts[parts.length - 1]}` };
      expect(
         await moveTableReferences(
            `WITH x AS (SELECT 1 AS a) SELECT o.id, 'it''s FROM orders' AS s FROM orders o JOIN "Main" . "Accounts" AS a ON o.a = a.id, x WHERE o.t IN (SELECT t FROM credible.main.t2) -- FROM orders`,
            place,
         ),
      ).toEqual({
         sql: `WITH x AS (SELECT 1 AS a) SELECT o.id, 'it''s FROM orders' AS s FROM dest.main.orders o JOIN dest.main.accounts AS a ON o.a = a.id, x WHERE o.t IN (SELECT t FROM dest.main.t2) -- FROM orders`,
      });
      // A reference after non-ASCII text is placed by character, not byte.
      expect(
         await moveTableReferences("SELECT 'é' AS e FROM orders", place),
      ).toEqual({ sql: "SELECT 'é' AS e FROM dest.main.orders" });
      expect(
         await moveTableReferences("SELECT * FROM secret.t", place),
      ).toEqual({ refused: "'secret.t'" });
      expect(await moveTableReferences("SELECT 1; SELECT 2", place)).toEqual({
         refused: "2 statements, where it may run one SELECT",
      });
   });

   it("holds a statement to the managed database's schemas and the extract schema", async () => {
      const read = async (sql: string) => {
         const parsed = await serializeSQL(sql);
         return boundCatalogReadsInParse(parsed.statements, SCOPE);
      };
      expect(
         await read("SELECT * FROM credible.extracts.orders__xaaaa"),
      ).toEqual({
         reads: { moved: [], extracts: ["orders__xaaaa"] },
      });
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
            {
               reads: { moved: [], extracts: ["orders__xaaaa"] },
            },
         ]);
      }
      // K-5: its generation read at any other version, or at none while a
      // snapshot is bound, is refused as out of scope, as is a table of the
      // managed connection's at a version.
      for (const sql of [
         "SELECT * FROM credible.extracts.orders__xaaaa AT (VERSION => 2)",
         "SELECT * FROM credible.extracts.orders__xaaaa",
         "SELECT * FROM credible.main.customers AT (VERSION => 3)",
      ]) {
         expect([sql, await readAt(sql)]).toEqual([
            sql,
            expect.objectContaining({ outOfScope: true }),
         ]);
      }
      // With no snapshot bound, a read at a version is out of scope too.
      expect(
         await read(
            "SELECT * FROM credible.extracts.orders__xaaaa AT (VERSION => 3)",
         ),
      ).toEqual({
         refused: "'credible.extracts.orders__xaaaa' at another version",
         outOfScope: true,
      });
      expect(await read("SELECT * FROM credible.main.customers")).toEqual({
         reads: { moved: [["main", "customers"]], extracts: [] },
      });
      // K-5: another table of the extract schema (another package's
      // extract, a stored table) is refused, at any version.
      for (const sql of [
         "SELECT * FROM credible.extracts.orders__xbbbb",
         "SELECT * FROM credible.extracts.orders__xbbbb AT (VERSION => 2)",
         "SELECT * FROM credible.extracts.events__p1234abcd",
      ]) {
         expect([sql, await read(sql)]).toEqual([
            sql,
            expect.objectContaining({ outOfScope: true }),
         ]);
      }
      // A function of DuckDB's own catalog, on the bound or a managed connection.
      expect("refused" in (await read("SELECT duckdb_api() AS v"))).toBe(true);
      expect(
         await managedCatalogRefusal("SELECT duckdb_api() AS v", "credible"),
      ).toBe("the function 'duckdb_api'");
      for (const sql of [
         "SELECT * FROM credible.crm.secret",
         "SELECT * FROM orders__xaaaa",
         "SELECT * FROM other.main.customers",
      ]) {
         expect([sql, "refused" in (await read(sql))]).toEqual([sql, true]);
      }
   });

   it("scopes a WITH's names as DuckDB binds them: never a later CTE, a recursive one to itself, a nested one inward", async () => {
      // What DuckDB itself reads, with a real table `b` beside a CTE `b`.
      const duck = session("probe");
      try {
         await duck.runSQL("CREATE TABLE b AS SELECT 'TABLE_B' AS x");
         const answer = async (sql: string) =>
            (await duck.runSQL(sql)).rows.map((r) => String(r.x));
         const cases: {
            sql: string;
            duckdb: string[];
            /** Whether an unqualified `b` is a real table read. */
            readsTable: boolean;
         }[] = [
            {
               // A forward reference: DuckDB reads the table.
               sql: "WITH a AS (SELECT * FROM b), b AS (SELECT 'CTE_B' AS x) SELECT * FROM a",
               duckdb: ["TABLE_B"],
               readsTable: true,
            },
            {
               // A CTE that is not recursive does not see itself.
               sql: "WITH b AS (SELECT * FROM b) SELECT * FROM b",
               duckdb: ["TABLE_B"],
               readsTable: true,
            },
            {
               // A backward reference reads the CTE.
               sql: "WITH b AS (SELECT 'CTE_B' AS x), a AS (SELECT * FROM b) SELECT * FROM a",
               duckdb: ["CTE_B"],
               readsTable: false,
            },
            {
               // A recursive CTE sees itself.
               sql: "WITH RECURSIVE b AS (SELECT 'CTE_B' AS x UNION ALL SELECT x FROM b WHERE false) SELECT * FROM b",
               duckdb: ["CTE_B"],
               readsTable: false,
            },
            {
               // A recursive CTE's anchor reads its own name as a table, ...
               sql: "WITH RECURSIVE b AS (SELECT x FROM b UNION ALL SELECT 'c' AS x) SELECT * FROM b",
               duckdb: ["TABLE_B", "c"],
               readsTable: true,
            },
            {
               // ... under UNION too, ...
               sql: "WITH RECURSIVE b AS (SELECT x FROM b UNION SELECT x FROM b WHERE false) SELECT * FROM b",
               duckdb: ["TABLE_B"],
               readsTable: true,
            },
            {
               // ... with USING KEY, ...
               sql: "WITH RECURSIVE b USING KEY (x) AS (SELECT x FROM b UNION SELECT x FROM b WHERE false) SELECT * FROM b",
               duckdb: ["TABLE_B"],
               readsTable: true,
            },
            {
               // ... in a scalar subquery of the anchor, ...
               sql: "WITH RECURSIVE b AS (SELECT (SELECT max(x) FROM b) AS x UNION ALL SELECT x FROM b WHERE false) SELECT * FROM b",
               duckdb: ["TABLE_B"],
               readsTable: true,
            },
            {
               // ... and nested in a subquery.
               sql: "SELECT * FROM (WITH RECURSIVE b AS (SELECT x FROM b UNION ALL SELECT x FROM b WHERE false) SELECT * FROM b)",
               duckdb: ["TABLE_B"],
               readsTable: true,
            },
            {
               // A nested WITH sees the outer one's names.
               sql: "WITH b AS (SELECT 'CTE_B' AS x) SELECT * FROM (WITH a AS (SELECT * FROM b) SELECT * FROM a)",
               duckdb: ["CTE_B"],
               readsTable: false,
            },
            {
               // A nested WITH shadows an outer name only after its own declaration.
               sql: "WITH b AS (SELECT 'CTE_B' AS x) SELECT * FROM (WITH a AS (SELECT * FROM b), b AS (SELECT 'INNER' AS x) SELECT * FROM a)",
               duckdb: ["CTE_B"],
               readsTable: false,
            },
         ];
         // Every case judged, so each one that is wrong is named.
         const judged = [];
         for (const { sql } of cases) {
            const parsed = (await serializeSQL(sql)).statements;
            const moved = await moveTableReferences(sql, (parts) => ({
               to: `credible.main.${parts.join("_")}`,
            }));
            judged.push({
               sql,
               duckdb: await answer(sql),
               checkSeesTable:
                  "refused" in boundCatalogReadsInParse(parsed, SCOPE),
               moverSeesTable:
                  "sql" in moved && moved.sql.includes("credible.main.b"),
            });
         }
         expect(judged).toEqual(
            cases.map(({ sql, duckdb, readsTable }) => ({
               sql,
               duckdb,
               checkSeesTable: readsTable,
               moverSeesTable: readsTable,
            })),
         );
      } finally {
         await duck.close();
      }
   });
});
