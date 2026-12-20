// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A database-tier build of a source on a managed DuckLake connection: it runs
 * on a session that holds the connection's own catalog read-write, lands in
 * the catalog's `main` (where the managed connection reads it), and is
 * refused before anything is written when its table or its reads leave what
 * the connection reads. The catalog is a DuckDB-file DuckLake every attach is
 * redirected to (test_helpers/extract_lake.ts).
 */

import { Manifest } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   ConnectionNotFoundError,
   ServerConfigurationError,
} from "../../../errors";
import { fakeSource } from "../../../test_helpers/materialization_test_fixtures";
import { fileLake, type FileLake } from "../../../test_helpers/extract_lake";
import { modelTextOutOfScope } from "../../connections/managed_catalog_scope";
import { entryDestination, type BuildInstruction } from "../domain/types";
import { onWritableConnection } from "./managed_build";
import { buildSource } from "./source_build";
import { markOwnedTable, probeTableHolder } from "./table_ownership";
import { atTableSite } from "./table_site";

describe.skipIf(process.platform === "win32")(
   "a build on a managed DuckLake connection",
   () => {
      let lake: FileLake;

      beforeAll(async () => {
         lake = await fileLake("lake");
         await lake.query(
            "CREATE TABLE lake.main.orders AS SELECT * FROM (VALUES (1, 'a', 10), (2, 'a', 5), (3, 'b', 7)) t(id, k, amount)",
            "CREATE VIEW lake.main.orders_v AS SELECT * FROM lake.main.orders",
            "CREATE SCHEMA lake.private",
         );
      }, 60_000);

      afterAll(() => lake?.restore());

      function build(sql: string, physicalTableName: string) {
         const instruction: BuildInstruction = {
            sourceEntityId: "abcdef1234567890",
            materializedTableId: "mt-1",
            generation: 1,
            physicalTableName,
            realization: "COPY",
         };
         return buildSource({
            persistSource: fakeSource({
               name: "orders_by_k",
               sourceEntityId: "abcdef1234567890",
               sql,
               connectionName: "lake",
               dialectName: "duckdb",
            }) as never,
            instruction,
            // The serve connection: never written through.
            connection: {
               name: "lake",
               dialectName: "duckdb",
               runSQL: () => {
                  throw new Error(
                     "the build wrote through the serve connection",
                  );
               },
            } as never,
            manifest: new Manifest(),
            environment: {
               getApiConnection: () => ({
                  ...lake.destination,
                  managed: true,
               }),
               getStorageDestination: () => {
                  throw new Error("no destination");
               },
               getEnvironmentName: () => "env",
               getEnvironmentPath: () => lake.environmentPath,
               managedStorageScope: async () => [lake.environmentPath],
            },
            builtEntries: {},
         });
      }

      it("writes the table into the catalog's main, read back as built", async () => {
         const entry = await build(
            "SELECT k, sum(amount) AS total FROM orders GROUP BY k",
            "orders_by_k",
         );
         expect(entry.physicalTableName).toBe("orders_by_k");
         expect(entry.connectionName).toBe("lake");
         expect(entryDestination(entry)).toBeUndefined();
         const rows = await lake.query(
            "SELECT k, total FROM lake.main.orders_by_k ORDER BY k",
         );
         expect(rows.map((r) => [r.k, Number(r.total)])).toEqual([
            ["a", 15],
            ["b", 7],
         ]);
      }, 60_000);

      it("refuses a table in a schema the connection does not read, writing nothing", async () => {
         await expect(
            build("SELECT * FROM orders", "private.orders_copy"),
         ).rejects.toThrow(
            /outside the schemas managed connection 'lake' reads/,
         );
         const rows = await lake.query(
            "SELECT count(*) AS n FROM information_schema.tables WHERE table_catalog = 'lake' AND table_name = 'orders_copy'",
         );
         expect(Number(rows[0].n)).toBe(0);
      }, 60_000);

      it("refuses a build that reads a view of the catalog", async () => {
         await expect(
            build("SELECT * FROM orders_v", "orders_from_view"),
         ).rejects.toThrow(/reads a view/);
      }, 60_000);

      it.each([
         [
            "DuckLake's metadata catalog",
            "SELECT * FROM __ducklake_metadata_lake.ducklake_table",
            "'__ducklake_metadata_lake.ducklake_table'",
         ],
         [
            "DuckDB's own catalog",
            "SELECT * FROM system.main.duckdb_tables",
            "'system.main.duckdb_tables'",
         ],
         [
            "a file through a replacement scan",
            "SELECT * FROM 'orders.parquet'",
            "'orders.parquet'",
         ],
         [
            "a file through a table function",
            "SELECT * FROM read_parquet('orders.parquet')",
            "the table function 'read_parquet'",
         ],
         [
            "the catalog through a function",
            "SELECT current_schemas(true) AS s",
            "the function 'current_schemas'",
         ],
      ])(
         "refuses a build that reads %s, as the serve connection would",
         async (_what, sql, named) => {
            await expect(build(sql, "orders_out")).rejects.toThrow(
               `its build names ${named}`,
            );
         },
         60_000,
      );

      it.each([
         ["VERSION", "SELECT * FROM orders AT (VERSION => 1)", "'orders'"],
         [
            "TIMESTAMP",
            "SELECT * FROM main.orders AT (TIMESTAMP => now() - INTERVAL 1 DAY)",
            "'main.orders'",
         ],
         [
            "VERSION, in mixed case and spacing",
            "select * from LAKE.Main.Orders at(Version=>1)",
            "'lake.main.orders'",
         ],
         [
            "VERSION, in a subquery",
            "SELECT * FROM (SELECT id FROM orders  At  (  VERSION   =>  1  )) AS base",
            "'orders'",
         ],
         [
            "VERSION, in a CTE",
            "WITH o AS (SELECT * FROM orders AT (VERSION => 1)) SELECT * FROM o",
            "'orders'",
         ],
      ])(
         "refuses a build that reads a table at a past snapshot (%s), as the serve side does",
         async (_what, sql, named) => {
            // The serve side's check of model text refuses the same read.
            expect(await modelTextOutOfScope(sql, "lake", new Set())).toBe(
               `${named} at another version`,
            );
            await expect(build(sql, "orders_then")).rejects.toThrow(
               `its build names ${named} at another version, and a build on a managed catalog reads only the base tables the connection itself reads.`,
            );
            const rows = await lake.query(
               "SELECT count(*) AS n FROM information_schema.tables WHERE table_catalog = 'lake' AND table_name = 'orders_then'",
            );
            expect(Number(rows[0].n)).toBe(0);
         },
         60_000,
      );

      it.each([
         [
            "a string literal",
            "SELECT 'AT (VERSION => 1)' AS s, id FROM orders",
            "orders_literal",
         ],
         [
            "a line comment",
            "SELECT id FROM orders -- AT (VERSION => 1)\n",
            "orders_line_comment",
         ],
         [
            "a block comment",
            "SELECT id FROM orders /* AT (TIMESTAMP => now()) */",
            "orders_block_comment",
         ],
      ])(
         "builds when the time-travel words are only in %s, as the serve side admits",
         async (_what, sql, table) => {
            expect(
               await modelTextOutOfScope(sql, "lake", new Set()),
            ).toBeUndefined();
            const entry = await build(sql, table);
            expect(entry.physicalTableName).toBe(table);
         },
         60_000,
      );

      it("writes a table named <catalog>.t into the catalog's main, as DuckDB resolves it", async () => {
         const entry = await build("SELECT id FROM orders", "lake.orders_ids");
         expect(entry.physicalTableName).toBe("lake.orders_ids");
         const rows = await lake.query(
            "SELECT count(*) AS n FROM lake.main.orders_ids",
         );
         expect(Number(rows[0].n)).toBe(3);
      }, 60_000);

      /** A managed connection's serve connection, attached read-only. */
      const readOnlyServe = () =>
         ({
            name: "lake",
            dialectName: "duckdb",
            runSQL: () => {
               throw new Error(
                  'Cannot execute statement of type "DROP" on database "lake" which is attached in read-only mode!',
               );
            },
         }) as never;
      const environment = () => ({
         getApiConnection: () => ({ ...lake.destination, managed: true }),
         getEnvironmentPath: () => lake.environmentPath,
      });

      it("marks a built table as the package's on a read-write session, not the read-only serve connection", async () => {
         await build("SELECT id FROM orders", "orders_marked");
         const context = {
            connectionFor: readOnlyServe,
            destinationFor: () => undefined,
            environmentPath: lake.environmentPath,
            apiConnectionFor: environment().getApiConnection,
         };
         await atTableSite(
            { connectionName: "lake" },
            context,
            (site) => markOwnedTable(site, "orders_marked", "env/pkg"),
            { write: true },
         );
         const holder = await atTableSite(
            { connectionName: "lake" },
            context,
            (site) => probeTableHolder(site, "orders_marked", "env/pkg"),
            { write: true },
         );
         expect(holder?.state).toBe("ours");
      }, 60_000);

      it("drops a managed connection's table on a read-write session, not the read-only serve connection", async () => {
         await build("SELECT id FROM orders", "orders_dropped");
         await onWritableConnection(
            environment(),
            "lake",
            readOnlyServe(),
            (connection) =>
               connection.runSQL("DROP TABLE IF EXISTS orders_dropped"),
         );
         const rows = await lake.query(
            "SELECT count(*) AS n FROM information_schema.tables WHERE table_catalog = 'lake' AND table_name = 'orders_dropped'",
         );
         expect(Number(rows[0].n)).toBe(0);
      }, 60_000);

      it("runs on the connection itself when it is not managed", async () => {
         let ran = "";
         await onWritableConnection(
            {
               getApiConnection: () => ({ ...lake.destination }),
               getEnvironmentPath: () => lake.environmentPath,
            },
            "lake",
            {
               dialectName: "duckdb",
               runSQL: async (sql: string) => {
                  ran = sql;
                  return { rows: [], totalRows: 0 };
               },
            } as never,
            (connection) => connection.runSQL("SELECT 1"),
         );
         expect(ran).toBe("SELECT 1");
      });
   },
);

describe("onWritableConnection, when the connection's config cannot be read", () => {
   const serve = {
      dialectName: "duckdb",
      runSQL: async () => ({ rows: [], totalRows: 0 }),
   } as never;

   it("refuses as a server error, never writing on the serve connection", async () => {
      let ran = false;
      const run = onWritableConnection(
         {
            getApiConnection: () => {
               throw new Error("config store unreadable");
            },
            getEnvironmentPath: () => "/env",
         },
         "lake",
         serve,
         async () => {
            ran = true;
         },
      );
      await expect(run).rejects.toBeInstanceOf(ServerConfigurationError);
      await expect(run).rejects.toThrow(
         /connection 'lake'.*config store unreadable/,
      );
      expect(ran).toBe(false);
   });

   it("runs on the connection itself when the environment does not configure it (a package's sandbox)", async () => {
      let ran = false;
      await onWritableConnection(
         {
            getApiConnection: (name) => {
               throw new ConnectionNotFoundError(
                  `Connection ${name} not found`,
               );
            },
            getEnvironmentPath: () => "/env",
         },
         "duckdb",
         serve,
         async () => {
            ran = true;
         },
      );
      expect(ran).toBe(true);
   });
});
