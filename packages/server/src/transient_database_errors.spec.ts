// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   ConnectionPoolExhaustedError,
   DatabaseBusyError,
   DuckDBInstanceReplacingError,
   DuckDBInstanceUnrecoverableError,
   DuckLakeCatalogUnavailableError,
   ManifestBindFailedError,
   noFreeDatabaseSessionMessage,
   StoreUnrecoverableError,
} from "./errors";
import { markDuckDBKiller } from "./service/duckdb_fatal";
import {
   INTERNAL_ERROR,
   INVALIDATED_ERROR,
} from "./test_helpers/duckdb_fatal_fake";
import {
   databaseFailureClass,
   type DatabaseFailureClass,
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
         noFreeDatabaseSessionMessage({
            connection: "warehouse",
            lane: "metadata",
            class: "query",
            catalogConnection: true,
            cap: 5,
            inUse: 5,
            waiting: 1,
            waitedMs: 10000,
            cause: "cap",
         }),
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

/** A killer as the hard close returns it: its text and its mark. */
function killer(message: string): Error {
   const error = new Error(message);
   markDuckDBKiller(error);
   return error;
}

const REPLACING = new DuckDBInstanceReplacingError().message;
const UNRECOVERABLE = new DuckDBInstanceUnrecoverableError().message;
const DRAIN_OVERDUE =
   "This connection's DuckDB instance was invalidated by an internal error and a call on it has not ended, so it is refused while that call runs; it is freed when the call ends and the instance closes, or by a server restart.";
const CATALOG = new DuckLakeCatalogUnavailableError("lake").message;
const STORE_LOST = new StoreUnrecoverableError().message;

/** One order for a failure, whatever its code or text would say on their own. */
const CLASS_ROWS: [string, unknown, DatabaseFailureClass | undefined][] = [
   ["a replacing refusal", new DuckDBInstanceReplacingError(), "transient"],
   ["its text, bare", REPLACING, "transient"],
   [
      "its text, as a schema read prefixes it",
      `Error fetching schema for public.t: ${REPLACING}`,
      "transient",
   ],
   [
      "its text, as a .sql() read prefixes it",
      `Invalid SQL, ${REPLACING}`,
      "transient",
   ],
   [
      "a replacing refusal wrapped by a step",
      new Error("load failed", { cause: new DuckDBInstanceReplacingError() }),
      "transient",
   ],
   ["a lost catalog", new DuckLakeCatalogUnavailableError("lake"), "transient"],
   ["its text, bare", CATALOG, "transient"],
   [
      "its text, prefixed",
      `Error fetching schema for lake.t: ${CATALOG}`,
      "transient",
   ],
   [
      "a replacing refusal that carries a permanent code",
      Object.assign(new DuckDBInstanceReplacingError(), { code: "53100" }),
      "transient",
   ],
   [
      "an instance lost until a restart",
      new DuckDBInstanceUnrecoverableError(),
      "unrecoverable",
   ],
   ["its text, bare", UNRECOVERABLE, "unrecoverable"],
   [
      "its text, prefixed",
      `Error fetching schema for public.t: ${UNRECOVERABLE}`,
      "unrecoverable",
   ],
   [
      "its text while a call on a dead instance has not ended, bare",
      DRAIN_OVERDUE,
      "unrecoverable",
   ],
   [
      "its text while a call on a dead instance has not ended, prefixed",
      `Error fetching schema for public.t: ${DRAIN_OVERDUE}`,
      "unrecoverable",
   ],
   ["the store lost", new StoreUnrecoverableError(), "unrecoverable"],
   ["its text, bare", STORE_LOST, "unrecoverable"],
   [
      "its text, prefixed",
      `Error fetching schema for public.t: ${STORE_LOST}`,
      "unrecoverable",
   ],
   [
      "an unrecoverable refusal wrapped by a step",
      new Error("load failed", { cause: new StoreUnrecoverableError() }),
      "unrecoverable",
   ],
   [
      "a refusal that also carries a transient code",
      Object.assign(new DuckDBInstanceUnrecoverableError(), {
         code: "ECONNRESET",
      }),
      "unrecoverable",
   ],
   ["a marked killer", killer(INTERNAL_ERROR), "fatal"],
   [
      "a killer a step wrapped",
      new Error("query failed", { cause: killer(INTERNAL_ERROR) }),
      "fatal",
   ],
   [
      "a killer that carries a transient code",
      Object.assign(killer(INTERNAL_ERROR), { code: "ECONNRESET" }),
      "fatal",
   ],
   ["fatal text, bare", INTERNAL_ERROR, "fatal"],
   ["fatal text on an error", new Error(INTERNAL_ERROR), "fatal"],
   [
      "another database's text, prefixed, that starts like the fatal error",
      `Error fetching schema for public.t: ${INTERNAL_ERROR}`,
      undefined,
   ],
   [
      "the answer of an instance already invalidated",
      INVALIDATED_ERROR,
      undefined,
   ],
   [
      "a table named with the replacing words",
      `Error fetching schema for public.t: Table with name "${REPLACING}" does not exist`,
      undefined,
   ],
   [
      "a table named with the unrecoverable words",
      `Catalog Error: Table with name ${UNRECOVERABLE} does not exist`,
      undefined,
   ],
   [
      "a busy database",
      new DatabaseBusyError("pg", "sorry, too many clients already"),
      "transient",
   ],
   [
      "a busy database whose detail is a replacing refusal",
      new DatabaseBusyError("duckdb", REPLACING),
      "transient",
   ],
   ["a permanent code", driverError("x", { code: "53100" }), undefined],
   ["nothing", undefined, undefined],
];

describe("databaseFailureClass", () => {
   for (const [label, failure, expected] of CLASS_ROWS) {
      it(`${label}: ${expected ?? "unclassified"}`, () => {
         expect(databaseFailureClass(failure)).toBe(expected);
         expect(isTransientDatabaseError(failure)).toBe(
            expected === "transient",
         );
         if (typeof failure === "string") {
            expect(isTransientDatabaseMessage(failure)).toBe(
               expected === "transient",
            );
         }
      });
   }
});
