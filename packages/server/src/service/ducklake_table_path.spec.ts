// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A DuckLake connection reads a one- or two-part table path under its own
// catalog, deciding on the path's parts, quoted or not, so a path the table
// route has quoted names the same table as the one it was given. Run against
// a real DuckLake catalog on local files.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   mock,
   spyOn,
} from "bun:test";
import { mkdirSync, mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import sinon from "sinon";
import type { components } from "../api";
import { ConnectionController } from "../controller/connection.controller";
import { BadRequestError, TableNotFoundError } from "../errors";
import { fakeOf } from "../test_helpers/store_fakes";
import {
   buildEnvironmentMalloyConfig,
   type EnvironmentMalloyConfig,
} from "./connection";
import { DUCKLAKE } from "./dialects/ducklake";
import * as lockdown from "./duckdb_lockdown";
import type { ConnectionAdmin } from "./environment_ports";

type ApiConnection = components["schemas"]["Connection"];

describe("a DuckLake connection's table paths", () => {
   let dir: string;
   let env: EnvironmentMalloyConfig;
   let connection: Connection;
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

   beforeAll(async () => {
      dir = mkdtempSync(join(tmpdir(), "ducklake-table-path-"));
      const catalogFile = join(dir, "catalog.ducklake");
      const data = join(dir, "data");
      mkdirSync(data);
      // Every attach of the catalog opens a DuckDB-file catalog, as
      // production opens its Postgres one.
      const attach = async (session: DuckDBConnection, alias: string) => {
         await session.runSQL("INSTALL ducklake");
         await session.runSQL("LOAD ducklake");
         await session.runSQL(
            `ATTACH 'ducklake:${catalogFile}' AS "${alias}" (DATA_PATH '${data}/')`,
         );
         lockdown.allowForLockdown(session, data);
         return true;
      };
      const seed = new DuckDBConnection("seed", ":memory:");
      await attach(seed, "lake");
      for (const sql of [
         "CREATE TABLE lake.main.orders AS SELECT 1 AS id",
         "CREATE SCHEMA lake.sales",
         "CREATE TABLE lake.sales.orders AS SELECT 2 AS amount",
         "DETACH lake",
      ]) {
         await seed.runSQL(sql);
      }
      await seed.close();
      spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
         (session, alias) => attach(session as DuckDBConnection, alias),
      );
      env = buildEnvironmentMalloyConfig([destination], dir);
      connection = (await env.malloyConfig.connections.lookupConnection(
         "lake",
      )) as Connection;
   });

   afterAll(async () => {
      await env?.releaseConnections().catch(() => {});
      mock.restore();
      rmSync(dir, { recursive: true, force: true });
   });

   const columnsOf = async (tablePath: string) => {
      const schema = await (
         connection as Connection & {
            fetchTableSchema(
               key: string,
               path: string,
            ): Promise<{ fields: { name: string }[] }>;
         }
      ).fetchTableSchema("t", tablePath);
      return schema.fields.map((f) => f.name);
   };

   it("reads a bare, a catalog-qualified, a quoted and a three-part path", async () => {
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
         expect({ tablePath, columns: await columnsOf(tablePath) }).toEqual({
            tablePath,
            columns: ["id"],
         });
      }
      expect(await columnsOf('"lake"."sales"."orders"')).toEqual(["amount"]);
      expect(await columnsOf("sales.orders")).toEqual(["amount"]);
   });

   it("holds a managed connection's read to its schemas on the path it reads", async () => {
      const managed = buildEnvironmentMalloyConfig(
         [{ ...destination, managed: true }],
         dir,
      );
      try {
         connection = (await managed.malloyConfig.connections.lookupConnection(
            "lake",
         )) as Connection;
         for (const tablePath of ["orders", "lake.orders", '"lake"."orders"']) {
            expect(await columnsOf(tablePath)).toEqual(["id"]);
         }
         for (const tablePath of [
            "sales.orders",
            '"sales"."orders"',
            '"lake"."sales"."orders"',
         ]) {
            await expect(columnsOf(tablePath)).rejects.toBeInstanceOf(
               BadRequestError,
            );
         }
      } finally {
         await managed.releaseConnections().catch(() => {});
         connection = (await env.malloyConfig.connections.lookupConnection(
            "lake",
         )) as Connection;
      }
   });

   it("serves the table route the same table for each spelling", async () => {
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
               getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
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
