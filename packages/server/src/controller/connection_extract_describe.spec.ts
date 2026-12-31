// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The extract describe route refuses a DuckDB-family origin (DuckDB,
 * DuckLake, MotherDuck) with a 400, `reason` `EXTRACT_DESCRIBE_ORIGIN_REFUSED`,
 * before anything binds, whatever the SQL.
 */

import type { Connection } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import sinon from "sinon";
import {
   ExtractDescribeOriginRefusedError,
   internalErrorToHttpError,
} from "../errors";
import type { ConnectionAdmin } from "../service/server_root/environment_ports";
import { ConnectionController } from "./connection.controller";

function controllerOver(type: string): {
   controller: ConnectionController;
   runSQL: sinon.SinonStub;
} {
   const runSQL = sinon.stub().rejects(new Error("never runs"));
   const controller = new ConnectionController({
      getEnvironment: sinon.stub().resolves({
         getApiConnection: () => ({ name: "c", type }),
      }),
   } as unknown as ConnectionAdmin);
   const internals = controller as unknown as {
      singleSelectKind: () => undefined;
      getMalloyConnection: () => Promise<Connection>;
   };
   internals.singleSelectKind = () => undefined;
   internals.getMalloyConnection = async () =>
      ({ name: "c", dialectName: "duckdb", runSQL }) as unknown as Connection;
   return { controller, runSQL };
}

describe("the extract describe route", () => {
   for (const [type, label] of [
      ["duckdb", "DuckDB"],
      ["ducklake", "DuckLake"],
      ["motherduck", "MotherDuck"],
   ]) {
      it(`refuses a ${type} connection with EXTRACT_DESCRIBE_ORIGIN_REFUSED, naming its type, before anything binds`, async () => {
         const { controller, runSQL } = controllerOver(type);
         let thrown: unknown;
         try {
            await controller.describeExtract("env", "c", {
               sql: "SELECT 1 AS a",
               columns: [{ name: "a" }],
            });
         } catch (err) {
            thrown = err;
         }
         expect(thrown).toBeInstanceOf(ExtractDescribeOriginRefusedError);
         expect((thrown as Error).message).toContain(
            `'c' is a ${label} connection`,
         );
         const http = internalErrorToHttpError(thrown as Error, { log: false });
         expect(JSON.stringify(http)).toContain(
            '"reason":"EXTRACT_DESCRIBE_ORIGIN_REFUSED"',
         );
         expect(JSON.stringify(http)).toContain('"status":400');
         expect(runSQL.called).toBe(false);
      });
   }

   it("names the file the SQL reads in its refusal", async () => {
      const { controller } = controllerOver("duckdb");
      await expect(
         controller.describeExtract("env", "c", {
            sql: 'SELECT * FROM "x"."csv"',
            columns: [{ name: "a" }],
         }),
      ).rejects.toThrow("x.csv reads a file");
   });
});
