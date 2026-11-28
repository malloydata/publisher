// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import sinon from "sinon";
import type { ConnectionAdmin } from "../service/environment_ports";
import { fakeOf } from "../test_helpers/store_fakes";
import { ConnectionController } from "./connection.controller";

/**
 * The connection resource's metadata operations through the controller: a
 * direct connection answers from Publisher's catalog reads over the table's
 * path (a bare name qualified by the schema), and a `publisher` proxy
 * connection forwards without opening a Malloy connection.
 */

function controllerOn(
   apiConnection: Record<string, unknown>,
   malloyConnection?: Connection,
): { controller: ConnectionController; opened: sinon.SinonStub } {
   const controller = new ConnectionController(
      fakeOf<ConnectionAdmin>({
         getEnvironment: sinon.stub().resolves({
            getApiConnection: () => apiConnection,
         }),
      }),
   );
   const internals = controller as unknown as {
      getMalloyConnection: (...args: unknown[]) => Promise<Connection>;
   };
   const opened = sinon
      .stub(internals, "getMalloyConnection")
      .resolves(malloyConnection as Connection);
   return { controller, opened };
}

describe("ConnectionController metadata operations", () => {
   let duckdb: DuckDBConnection;
   // In-memory DuckDB instances are shared in process: a schema of its own.
   const S = `ccm_${Math.random().toString(36).slice(2, 8)}`;
   const realFetch = globalThis.fetch;
   beforeAll(async () => {
      duckdb = new DuckDBConnection("warehouse", ":memory:");
      await duckdb.runSQL(`CREATE SCHEMA ${S}`);
      await duckdb.runSQL(`CREATE TABLE ${S}.t (id INTEGER, name VARCHAR)`);
      await duckdb.runSQL(`INSERT INTO ${S}.t VALUES (1, 'a'), (2, 'b')`);
   });
   afterAll(async () => {
      await duckdb.runSQL(`DROP SCHEMA ${S} CASCADE`);
      await duckdb.close();
   });
   afterEach(() => {
      sinon.restore();
      globalThis.fetch = realFetch;
   });

   it("qualifies a bare table name by its schema on a direct connection", async () => {
      const { controller } = controllerOn(
         { name: "warehouse", type: "duckdb" },
         duckdb,
      );
      const metadata = await controller.getColumnMetadata(
         "e",
         "warehouse",
         S,
         "t",
      );
      expect(metadata).toMatchObject({
         status: "answered",
         resource: `${S}.t`,
         method: "catalog",
         columns: [
            { name: "id", nativeType: "INTEGER", collation: null },
            { name: "name", nativeType: "VARCHAR", collation: "binary" },
         ],
      });
      const stats = await controller.getTableStats(
         "e",
         "warehouse",
         S,
         `${S}.t`,
      );
      expect(stats).toMatchObject({ method: "counted", rowCount: 2 });
   });

   it("forwards a publisher proxy's operations without opening a connection", async () => {
      const urls: string[] = [];
      globalThis.fetch = (async (url: unknown) => {
         urls.push(String(url));
         return new Response(
            JSON.stringify({
               status: "answered",
               resource: "s.t",
               method: "catalog",
               asOf: "2026-11-28T00:00:00.000Z",
               rowCount: 9,
               bytes: null,
               lastModified: null,
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
         );
      }) as typeof fetch;
      const { controller, opened } = controllerOn({
         name: "lake",
         type: "publisher",
         publisherConnection: {
            connectionUri:
               "https://host.example/api/v0/projects/p/connections/lake",
         },
      });
      const stats = await controller.getTableStats("e", "lake", "s", "s.t");
      expect(urls).toEqual([
         "https://host.example/api/v0/projects/p/connections/lake/schemas/s/tables/s.t/stats",
      ]);
      expect(stats).toMatchObject({ method: "host", rowCount: 9 });
      expect(opened.called).toBe(false);
   });
});
