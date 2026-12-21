// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A DuckLake connection reads a one- or two-part table path under its own
// catalog, deciding on the path's parts, quoted or not, so a path the table
// route has quoted names the same table as the one it was given. Run against
// a real DuckLake catalog on local files.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { describe, expect, it, spyOn } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import sinon from "sinon";
import type { components } from "../../api";
import { ConnectionController } from "../../controller/connection.controller";
import { BadRequestError, TableNotFoundError } from "../../errors";
import { fakeOf } from "../../test_helpers/store_fakes";
import { buildEnvironmentMalloyConfig } from "./connection";
import { DUCKLAKE } from "./types/ducklake";
import * as lockdown from "../duckdb/duckdb_lockdown";
import type { ConnectionAdmin } from "../server_root/environment_ports";

type ApiConnection = components["schemas"]["Connection"];

const destination = {
   name: "lake",
   type: "ducklake",
   ducklakeConnection: {
      catalog: {
         postgresConnection: { host: "h", databaseName: "d", userName: "u" },
      },
      storage: { bucketUrl: "unused/" },
   },
} as ApiConnection;

/**
 * Runs `test` over a DuckLake connection to a catalog of its own, on local
 * files: `lake.main.orders` (`id`) and `lake.sales.orders` (`amount`). Every
 * attach of the catalog opens that DuckDB-file catalog, as production opens
 * its Postgres one. Each call has its own catalog file, and every handle on
 * it is closed before the call returns, so no other spec, or later call,
 * shares any of its state.
 */
async function withLake(
   apiConnection: ApiConnection,
   test: (connection: Connection) => Promise<void>,
): Promise<void> {
   const dir = mkdtempSync(join(tmpdir(), "ducklake-table-path-"));
   const catalogFile = join(dir, "catalog.ducklake");
   const data = join(dir, "data");
   mkdirSync(data);
   const attach = async (session: DuckDBConnection, alias: string) => {
      await session.runSQL("INSTALL ducklake");
      await session.runSQL("LOAD ducklake");
      await session.runSQL(
         `ATTACH 'ducklake:${catalogFile}' AS "${alias}" (DATA_PATH '${data}/')`,
      );
      lockdown.allowForLockdown(session, data);
      return true;
   };
   // A database file of its own: an in-memory DuckDB instance is shared
   // with every other spec in the process that opens one.
   const seed = new DuckDBConnection("seed", join(dir, "seed.duckdb"));
   try {
      await attach(seed, "lake");
      for (const sql of [
         "CREATE TABLE lake.main.orders AS SELECT 1 AS id",
         "CREATE SCHEMA lake.sales",
         "CREATE TABLE lake.sales.orders AS SELECT 2 AS amount",
         "DETACH lake",
      ]) {
         await seed.runSQL(sql);
      }
   } finally {
      await seed.close();
   }
   const attachSpy = spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
      (session, alias) => attach(session as DuckDBConnection, alias),
   );
   const env = buildEnvironmentMalloyConfig([apiConnection], dir);
   try {
      await test(
         (await env.malloyConfig.connections.lookupConnection(
            "lake",
         )) as Connection,
      );
   } finally {
      await env.releaseConnections();
      attachSpy.mockRestore();
      rmSync(dir, { recursive: true, force: true });
   }
}

/** The columns `connection` reads for `tablePath`. */
async function columnsOf(
   connection: Connection,
   tablePath: string,
): Promise<string[]> {
   const schema = await (
      connection as Connection & {
         fetchTableSchema(
            key: string,
            path: string,
         ): Promise<{ fields: { name: string }[] }>;
      }
   ).fetchTableSchema("t", tablePath);
   return schema.fields.map((f) => f.name);
}

describe("a DuckLake connection's table paths", () => {
   it("reads a bare, a catalog-qualified, a quoted and a three-part path", async () => {
      await withLake(destination, async (connection) => {
         for (const tablePath of [
            "orders",
            '"orders"',
            "lake.orders",
            '"lake"."orders"',
            "main.orders",
            '"main"."orders"',
            "lake.main.orders",
            '"lake"."main"."orders"',
         ]) {
            expect({
               tablePath,
               columns: await columnsOf(connection, tablePath),
            }).toEqual({ tablePath, columns: ["id"] });
         }
         expect(await columnsOf(connection, '"lake"."sales"."orders"')).toEqual(
            ["amount"],
         );
         expect(await columnsOf(connection, "sales.orders")).toEqual([
            "amount",
         ]);
      });
   });

   it("holds a managed connection's read to its schemas on the path it reads", async () => {
      await withLake({ ...destination, managed: true }, async (connection) => {
         for (const tablePath of ["orders", "lake.orders", '"lake"."orders"']) {
            expect(await columnsOf(connection, tablePath)).toEqual(["id"]);
         }
         for (const tablePath of [
            "sales.orders",
            '"sales"."orders"',
            '"lake"."sales"."orders"',
         ]) {
            await expect(
               columnsOf(connection, tablePath),
            ).rejects.toBeInstanceOf(BadRequestError);
         }
      });
   });

   it("serves the table route the same table for each spelling", async () => {
      await withLake(destination, async (connection) => {
         const controller = new ConnectionController(
            fakeOf<ConnectionAdmin>({
               getEnvironment: sinon.stub().resolves({
                  getApiConnection: sinon.stub().returns(destination),
               }),
            }),
         );
         sinon
            .stub(
               controller as unknown as {
                  getMalloyConnection: (
                     ...args: unknown[]
                  ) => Promise<Connection>;
               },
               "getMalloyConnection",
            )
            .resolves(connection);
         try {
            // [schema the route names, path as given]
            for (const [schemaName, tablePath] of [
               ["orders", "orders"],
               ["main", "orders"],
               ["lake", "lake.orders"],
               ["main", "main.orders"],
               ["lake", '"lake"."orders"'],
               ["lake", "lake.main.orders"],
            ]) {
               const table = await controller.getTable(
                  "env",
                  "lake",
                  schemaName,
                  tablePath,
               );
               expect({ tablePath, columns: table.columns }).toEqual({
                  tablePath,
                  columns: [{ name: "id", type: "number" }],
               });
            }
            await expect(
               controller.getTable("env", "lake", "main", "orders LIMIT 0"),
            ).rejects.toBeInstanceOf(TableNotFoundError);
         } finally {
            sinon.restore();
         }
      });
   });
});
