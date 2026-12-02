// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   ConnectionPoolExhaustedError,
   DatabaseBusyError,
   ManifestBindFailedError,
   noFreeDatabaseSessionMessage,
} from "./errors";
import {
   isTransientDatabaseError,
   isTransientDatabaseMessage,
   refuseTransientlyUnread,
   TransientTableReadError,
} from "./transient_database_errors";

/** An Error as a driver raises it: a message and a `code`. */
function driverError(
   message: string,
   fields: Record<string, unknown> = {},
): Error {
   return Object.assign(new Error(message), fields);
}

/**
 * The shapes node-pg 8.23.1 raises, recorded against a real Postgres 16
 * (max_connections reached by other clients, a wrong port, a wrong password,
 * a missing database, `pg_terminate_backend`, a statement timeout, a pool
 * with no free session, a connect to an address that never answers). Each
 * row is the error's `code` (absent when pg sets none) and its message.
 */
const ROWS: [string, Error | string, boolean][] = [
   // Transient by code.
   [
      "53300 too many clients",
      driverError("sorry, too many clients already", { code: "53300" }),
      true,
   ],
   [
      "57P01 admin shutdown",
      driverError("terminating connection due to administrator command", {
         code: "57P01",
      }),
      true,
   ],
   ["57P02 crash shutdown", driverError("x", { code: "57P02" }), true],
   [
      "57P03 cannot connect now",
      driverError("the database system is starting up", { code: "57P03" }),
      true,
   ],
   ["08006 connection failure", driverError("x", { code: "08006" }), true],
   [
      "08003 connection does not exist",
      driverError("x", { code: "08003" }),
      true,
   ],
   [
      "08001 could not establish (retried within the cap)",
      driverError("x", { code: "08001" }),
      true,
   ],
   ["ECONNRESET", driverError("read ECONNRESET", { code: "ECONNRESET" }), true],
   [
      "ECONNREFUSED (a wrong port too: retried within the cap)",
      driverError("connect ECONNREFUSED 127.0.0.1:55899", {
         code: "ECONNREFUSED",
      }),
      true,
   ],
   [
      "EAI_AGAIN (retried within the cap)",
      driverError("getaddrinfo EAI_AGAIN db", { code: "EAI_AGAIN" }),
      true,
   ],
   [
      "MySQL 1040 too many connections",
      driverError("Too many connections", {
         code: "ER_CON_COUNT_ERROR",
         errno: 1040,
      }),
      true,
   ],
   [
      "Azure SQL 10928 request limit",
      driverError("Resource ID : 1. The request limit …", { number: 10928 }),
      true,
   ],
   [
      "Azure SQL 10929 resource limit",
      driverError("Resource ID : 1. The … minimum guarantee …", {
         number: 10929,
      }),
      true,
   ],
   // Transient with no code.
   [
      "pg-pool wait timeout",
      new Error("timeout exceeded when trying to connect"),
      true,
   ],
   [
      "pg connect timeout",
      new Error("Connection terminated due to connection timeout", {
         cause: new Error("Connection terminated unexpectedly"),
      }),
      true,
   ],
   ["session lost", new Error("Connection terminated unexpectedly"), true],
   [
      "this server's session cap",
      new ConnectionPoolExhaustedError(
         noFreeDatabaseSessionMessage("warehouse", 5, 30),
      ),
      true,
   ],
   [
      "busy load over a too-many-clients read",
      new DatabaseBusyError(
         "warehouse",
         "Error fetching schema for public.t: sorry, too many clients already",
      ),
      true,
   ],
   [
      "wrapped: the code is on the cause",
      new Error("Failed to get schemas", {
         cause: driverError("sorry, too many clients already", {
            code: "53300",
         }),
      }),
      true,
   ],
   // Never transient, by code, whatever the message says.
   [
      "28P01 bad password",
      driverError('password authentication failed for user "u"', {
         code: "28P01",
      }),
      false,
   ],
   [
      "28000 invalid authorization",
      driverError("no pg_hba.conf entry for host", { code: "28000" }),
      false,
   ],
   [
      "3D000 unknown database",
      driverError('database "nodb" does not exist', { code: "3D000" }),
      false,
   ],
   [
      "53100 disk full",
      driverError("could not extend file", { code: "53100" }),
      false,
   ],
   [
      "57014 statement timeout",
      driverError("canceling statement due to statement timeout", {
         code: "57014",
      }),
      false,
   ],
   [
      "a permanent code wins over a transient message",
      driverError("sorry, too many clients already", { code: "28P01" }),
      false,
   ],
   [
      "a permanent code on the cause wins over a transient wrapper message",
      new Error("timeout exceeded when trying to connect", {
         cause: driverError("x", { code: "3D000" }),
      }),
      false,
   ],
   [
      "a busy load over a statement timeout",
      new DatabaseBusyError(
         "warehouse",
         "Error fetching schema for public.t: canceling statement due to statement timeout",
      ),
      false,
   ],
   [
      "a busy load over out of shared memory",
      new DatabaseBusyError(
         "warehouse",
         "Error fetching schema for public.t: out of shared memory",
      ),
      false,
   ],
   // Neither: the statement, the model or the config.
   ["ENOTFOUND (a wrong host)", driverError("x", { code: "ENOTFOUND" }), false],
   [
      "a missing relation",
      driverError('relation "t" does not exist', { code: "42P01" }),
      false,
   ],
   [
      "a syntax error quoting a transient phrase",
      new Error('syntax error at or near "sorry, too many clients already"'),
      false,
   ],
   ["no error at all", new Error("something else"), false],
   // A host name with several addresses (`localhost`: ::1 and 127.0.0.1):
   // node's connect raises an AggregateError, its message empty.
   [
      "refused connects to every address, the code on the aggregate",
      Object.assign(
         new AggregateError(
            [
               driverError("connect ECONNREFUSED ::1:1", {
                  code: "ECONNREFUSED",
               }),
               driverError("connect ECONNREFUSED 127.0.0.1:1", {
                  code: "ECONNREFUSED",
               }),
            ],
            "",
         ),
         { code: "ECONNREFUSED" },
      ),
      true,
   ],
   [
      "refused connects to every address, the codes only on its members",
      new AggregateError(
         [
            driverError("connect ECONNREFUSED ::1:1", {
               code: "ECONNREFUSED",
            }),
         ],
         "",
      ),
      true,
   ],
   [
      "pg: a client whose connection failed, used again",
      new Error(
         "Client has encountered a connection error and is not queryable",
      ),
      true,
   ],
   [
      "schema read: a client whose connection failed",
      "Error fetching schema for public.t: Client has encountered a connection error and is not queryable",
      true,
   ],
   // As a schema read reports them: text, the code dropped.
   [
      "schema read: too many clients",
      "Error fetching schema for public.t: sorry, too many clients already",
      true,
   ],
   [
      "schema read: refused connect",
      "Error fetching schema for public.t: connect ECONNREFUSED 127.0.0.1:55899",
      true,
   ],
   [
      "schema read: admin shutdown",
      "Error fetching schema for public.t: terminating connection due to administrator command",
      true,
   ],
   [
      "schema read: bad password",
      'Error fetching schema for public.t: password authentication failed for user "postgres"',
      false,
   ],
   [
      "schema read: unknown database",
      'Error fetching schema for public.t: database "nodb" does not exist',
      false,
   ],
   [
      "schema read: statement timeout",
      "Error fetching schema for public.t: canceling statement due to statement timeout",
      false,
   ],
   [
      ".sql() read: pool wait",
      "Invalid SQL, timeout exceeded when trying to connect",
      true,
   ],
];

describe("isTransientDatabaseError", () => {
   for (const [label, error, transient] of ROWS) {
      it(`${label}: ${transient ? "transient" : "not transient"}`, () => {
         expect(isTransientDatabaseError(error)).toBe(transient);
         if (typeof error === "string") {
            expect(isTransientDatabaseMessage(error)).toBe(transient);
         }
      });
   }

   it("reads nothing that is not an error as transient", () => {
      expect(isTransientDatabaseError(undefined)).toBe(false);
      expect(isTransientDatabaseError(null)).toBe(false);
      expect(isTransientDatabaseError({ code: "53300" })).toBe(false);
      expect(isTransientDatabaseMessage(undefined)).toBe(false);
   });

   it("reads a bind's transient table read as transient, wrapped or not", () => {
      const error = new TransientTableReadError(["t1"], "Too many connections");
      expect(isTransientDatabaseError(error)).toBe(true);
      expect(
         isTransientDatabaseError(
            new ManifestBindFailedError("s3://b/m.json", error, false),
         ),
      ).toBe(true);
   });
});

describe("refuseTransientlyUnread", () => {
   it("throws only for a served table whose read failed transiently, naming each", () => {
      const served = new Set(["read", "gone", "denied", "busy"]);
      expect(() => refuseTransientlyUnread(undefined, served)).not.toThrow();
      expect(() =>
         refuseTransientlyUnread(
            new Map([
               ["read", { columns: [{ name: "a", type: "number" }] }],
               ["gone", { unread: "not_found" as const }],
               [
                  "denied",
                  {
                     unread: "catalog_query_failed" as const,
                     detail: "permission denied",
                  },
               ],
            ]),
            served,
         ),
      ).not.toThrow();
      let thrown: unknown;
      try {
         refuseTransientlyUnread(
            new Map([
               ["read", { columns: [{ name: "a", type: "number" }] }],
               [
                  "busy",
                  {
                     unread: "catalog_query_failed" as const,
                     detail: "sorry, too many clients already",
                     transient: true as const,
                  },
               ],
            ]),
            served,
         );
      } catch (error) {
         thrown = error;
      }
      expect(thrown).toBeInstanceOf(TransientTableReadError);
      expect((thrown as TransientTableReadError).sourceEntityIds).toEqual([
         "busy",
      ]);
      expect((thrown as Error).message).toContain(
         "sorry, too many clients already",
      );
   });

   it("lets a table served live now bind, whatever its read", () => {
      const busy = new Map([
         [
            "busy",
            {
               unread: "timed_out" as const,
               transient: true as const,
            },
         ],
      ]);
      expect(() => refuseTransientlyUnread(busy, new Set())).not.toThrow();
      expect(() =>
         refuseTransientlyUnread(busy, new Set(["other"])),
      ).not.toThrow();
   });
});
