// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import sinon from "sinon";
import {
   ConnectionPoolExhaustedError,
   databaseBusyMarker,
   internalErrorToHttpError,
} from "../errors";
import { EnvironmentPooledPostgresConnection } from "../service/connections/connection";
import { EnvironmentSQLServerConnection } from "../service/connections/sqlserver_connection";
import type { ConnectionAdmin } from "../service/server_root/environment_ports";
import { fakeOf } from "../test_helpers/store_fakes";
import { ConnectionController } from "./connection.controller";

const postgres = {
   name: "pg_busy_test",
   type: "postgres" as const,
   postgresConnection: {
      host: "busy.example.com",
      port: 5432,
      databaseName: "d",
      userName: "u",
      password: "a-password-value",
   },
};

/** The broker's refusal, as it answers a probe that waited out its deadline. */
function refusal(): ConnectionPoolExhaustedError {
   return ConnectionPoolExhaustedError.forSessions({
      connection: postgres.name,
      class: "query",
      catalogConnection: true,
      cap: 4,
      inUse: 4,
      waiting: 1,
      waitedMs: 10_000,
      cause: "cap",
   });
}

describe("POST /connections/test when the server has no database session", () => {
   afterEach(() => sinon.restore());
   const controller = () =>
      new ConnectionController(fakeOf<ConnectionAdmin>({}));

   it("answers 503 CONNECTION_POOL_EXHAUSTED with its pool and Retry-After, not a failed test", async () => {
      sinon
         .stub(EnvironmentPooledPostgresConnection.prototype, "test")
         .rejects(refusal());
      const error = (await controller()
         .testConnectionConfiguration(postgres as never)
         .catch((e) => e)) as ConnectionPoolExhaustedError;
      expect(error).toBeInstanceOf(ConnectionPoolExhaustedError);
      // The message keeps the phrase hosts already match.
      expect(databaseBusyMarker(error.message)).toBe(
         "has no free database session",
      );
      const answer = internalErrorToHttpError(error, { log: false });
      expect(answer.status).toBe(503);
      expect(answer.headers?.["Retry-After"]).toBe("5");
      expect(answer.json).toMatchObject({
         reason: "CONNECTION_POOL_EXHAUSTED",
         pool: {
            connection: postgres.name,
            class: "query",
            catalogConnection: true,
            cause: "cap",
         },
      });
   });

   it("finds the refusal under a wrapping error", async () => {
      sinon
         .stub(EnvironmentPooledPostgresConnection.prototype, "test")
         .rejects(new Error("probe failed", { cause: refusal() }));
      await expect(
         controller().testConnectionConfiguration(postgres as never),
      ).rejects.toBeInstanceOf(ConnectionPoolExhaustedError);
   });

   it("answers the same 503 for a SQL Server test", async () => {
      sinon
         .stub(EnvironmentSQLServerConnection.prototype, "test")
         .rejects(refusal());
      await expect(
         controller().testConnectionConfiguration({
            name: "mssql_busy_test",
            type: "sqlserver",
            sqlserverConnection: {
               server: "busy.example.com",
               database: "d",
               user: "u",
               password: "a-password-value",
            },
         } as never),
      ).rejects.toBeInstanceOf(ConnectionPoolExhaustedError);
   });

   it("still answers 200 status failed for a credential failure", async () => {
      sinon
         .stub(EnvironmentPooledPostgresConnection.prototype, "test")
         .rejects(new Error('password authentication failed for user "u"'));
      const status = await controller().testConnectionConfiguration(
         postgres as never,
      );
      expect(status.status).toBe("failed");
      expect(status.errorMessage).toContain("password authentication failed");
   });
});
