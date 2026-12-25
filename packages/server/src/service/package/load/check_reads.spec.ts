// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The binding check's read bounds (docs/inputs.md, §4): a read past the
// load's deadline is never started, and a table whose native-type read
// failed is unknown, never taken as unchanged.
import { describe, expect, it } from "bun:test";
import {
   affirmativeUnreadCode,
   checkReadInput,
   type LiveRelation,
} from "../../inputs/binding_check";
import {
   applyNativeReadings,
   beforeDeadline,
   confirmMissing,
   declaredFindings,
   LATE,
   MISSING_CONFIRM_DELAY_MS,
   thrownCheckProblems,
   unreadForNow,
} from "./check_reads";

describe("a check read bounded by the load's deadline", () => {
   it("is never started past the deadline", async () => {
      let started = 0;
      const answer = await beforeDeadline(async () => {
         started++;
         return "read";
      }, performance.now() - 1);
      expect(answer).toBe(LATE);
      expect(started).toBe(0);
   });

   it("answers a read that settles in time, and LATE for one that does not", async () => {
      expect(
         await beforeDeadline(async () => "read", performance.now() + 1_000),
      ).toBe("read");
      expect(
         await beforeDeadline(
            () => new Promise<string>(() => undefined),
            performance.now() + 10,
         ),
      ).toBe(LATE);
   });
});

describe("a table's native types, as the check reads them", () => {
   const schema = { fields: [{ name: "amount", type: "number" }] };
   const relation = (): LiveRelation => ({ schema });

   it("are set from a reading with columns", () => {
      const live = new Map([["k", relation()]]);
      applyNativeReadings(live, [{ key: "k", readingKey: "r" }], {
         r: { columns: [{ name: "amount", nativeType: "DECIMAL(18,3)" }] },
      });
      expect(live.get("k")?.nativeTypes?.get("amount")).toBe("DECIMAL(18,3)");
      expect(live.get("k")?.incomplete).toBeUndefined();
   });

   it.each(["timed_out", "catalog_query_failed", "connection_failed"] as const)(
      "are unknown when the table's own read failed (%p): incomplete, so a refused input is not healed",
      (unread) => {
         const live = new Map([["k", relation()]]);
         applyNativeReadings(live, [{ key: "k", readingKey: "r" }], {
            r: { unread },
         });
         expect(live.get("k")?.incomplete).toEqual(["native"]);
      },
   );

   it("are unknown when the reading is missing", () => {
      const live = new Map([["k", relation()]]);
      applyNativeReadings(live, [{ key: "k", readingKey: "r" }], {});
      expect(live.get("k")?.incomplete).toEqual(["native"]);
   });

   it("stand on Malloy's types for a table the catalog holds none for by its nature", () => {
      const live = new Map([["k", relation()]]);
      applyNativeReadings(live, [{ key: "k", readingKey: "r" }], {
         r: { unread: "unparseable" },
      });
      expect(live.get("k")?.incomplete).toBeUndefined();
   });
});

describe("a check read the database turned away", () => {
   it("is incomplete when the database was busy or timed the read out", () => {
      for (const error of [
         "canceling statement due to statement timeout",
         "Error fetching schema for public.t: sorry, too many clients already",
      ]) {
         expect(unreadForNow({ error })).toEqual({
            incomplete: ["structure"],
            error,
         });
      }
   });

   it("stays a failed read when the table is gone", () => {
      for (const error of [
         'relation "public.t" does not exist',
         "Catalog Error: Table with name t does not exist!",
      ]) {
         expect(unreadForNow({ error })).toEqual({ error });
      }
   });

   it("stays a failed read when DuckDB refuses a .sql()'s own SQL, and only then", () => {
      const lasting =
         "Catalog Error: Scalar Function with name f does not exist!";
      expect(unreadForNow({ error: lasting }, "sql")).toEqual({
         error: lasting,
      });
      for (const [error, kind] of [
         [lasting, "table"],
         ["IO Error: Permission denied", "sql"],
      ] as const) {
         expect(unreadForNow({ error }, kind)).toEqual({
            incomplete: ["structure"],
            error,
         });
      }
   });

   it("refuses each dialect's missing table, in the driver's own words", () => {
      for (const error of [
         // db-postgres: postgres_connection.js:291 throws it when
         // information_schema has no rows, and :336 prefixes it.
         "Error fetching schema for public.t: Unable to read schema.",
         // Databricks: as database_swap.spec.ts:374 records it.
         "Error fetching schema for main.s.orders: [TABLE_OR_VIEW_NOT_FOUND] The table or view `orders` cannot be found.",
         // SQL Server: as sqlserver_describe.spec.ts:155 records it.
         "Invalid object name 'dbo.missing'.",
         // BigQuery: as errors.spec.ts:1197 records it.
         "Not found: Table proj:dataset.table was not found in location US",
      ]) {
         expect(unreadForNow({ error })).toEqual({ error });
         expect(affirmativeUnreadCode(error)).toBe("load-table-missing");
      }
   });

   // A shared role's revoke, a container gone, or a credential, extension
   // or download failure says nothing of one table: incomplete, keeping the
   // verdict the input had, never a refusal that sticks after it recovers.
   it("is incomplete when the read was refused or names no one table", () => {
      for (const error of [
         "permission denied for table t",
         "permission denied for schema analytics",
         "Access Denied: Table p:d.t: User does not have permission",
         "SQL access control error: Insufficient privileges to operate on table 'T'",
         "SELECT command denied to user 'u'@'h' for table 't'",
         "The SELECT permission was denied on the object 't'",
         "[INSUFFICIENT_PERMISSIONS] User does not have permission SELECT on table",
         "PERMISSION_DENIED: User does not have SELECT on table",
         // Snowflake: as errors.spec.ts:1076 records it.
         "SQL compilation error:\nSchema 'SALES_DB.FINANCE' does not exist or not authorized.",
         "SQL compilation error:\nTable 'SALES_DB.FINANCE.ORDERS' does not exist or not authorized.",
         "Not found: Dataset proj:analytics was not found in location US",
         "IO Error: Credentials not found for s3://bucket/x.parquet",
         'IO Error: Extension "x" not found.',
         "HTTP Error: HTTP GET error on 'https://x/y.parquet' (HTTP 404 Not Found)",
      ]) {
         expect(unreadForNow({ error })).toEqual({
            incomplete: ["structure"],
            error,
         });
         expect(affirmativeUnreadCode(error)).toBeUndefined();
      }
   });

   it("is incomplete for any failure that does not say the table is gone or not permitted", () => {
      for (const error of [
         "getaddrinfo ENOTFOUND db.example.com",
         "connect EHOSTUNREACH 10.0.0.5:5432",
         "connect ENETUNREACH 10.0.0.5:5432",
         "could not connect to server: Connection refused",
         "Connection terminated: connection closed",
         "rateLimitExceeded: Exceeded rate limits",
         "backendError: Backend error. Please try again.",
         "Snowflake request timed out",
         "Warehouse 'W' is resuming",
         "something this check has never seen",
         // Logins refused, as errors.spec.ts:765 and :774 record them: a bad
         // credential refuses no input.
         "Access denied for user 'root'@'192.168.215.1' (using password: YES)",
         "Login failed for user 'sa'.",
         'password authentication failed for user "reader"',
         // The connection as a whole: its database gone or not granted, its
         // role or warehouse not there, refuses no input either.
         'database "analytics" does not exist',
         "permission denied for database analytics",
         "Role 'ANALYST' specified in the connect string does not exist or not authorized.",
         "The requested database does not exist or not authorized.",
         "The requested warehouse does not exist or not authorized.",
         "PERMISSION_DENIED: User does not have CAN_USE on warehouse abc123.",
      ]) {
         expect(unreadForNow({ error })).toEqual({
            incomplete: ["structure"],
            error,
         });
      }
      // An input stuck as incomplete says why, redacted.
      const input = {
         connectionName: "pg",
         handle: "public.t",
         kind: "table" as const,
         origin: "inferred" as const,
         columns: [],
      };
      const [finding] = checkReadInput(
         input,
         unreadForNow({
            error: "getaddrinfo ENOTFOUND db.example.com (postgres://u:hunter2@db.example.com/x)",
         }),
         ["s"],
         ["s"],
      ).findings;
      expect(finding.code).toBe("load-check-incomplete");
      expect(finding.why).toContain("getaddrinfo ENOTFOUND db.example.com");
      expect(finding.why).not.toContain("hunter2");
      // A read that answered neither a schema nor an error is unknown too.
      expect(unreadForNow({})).toEqual({ incomplete: ["structure"] });
   });

   it("is incomplete when the declared check file's own read was turned away, and refuses on a real problem", () => {
      const input = {
         connectionName: "pg",
         handle: "public.t",
         kind: "virtual" as const,
         origin: "declared" as const,
         columns: [],
      };
      const codes = (message: string, confirmedMissing = true) =>
         declaredFindings(input, [{ message }], ["s"], confirmedMissing).map(
            (f) => [f.code, f.severity],
         );
      expect(
         codes(
            "Error fetching schema for public.t: canceling statement due to statement timeout",
         ),
      ).toEqual([["load-check-incomplete", "warn"]]);
      expect(codes('relation "public.t" does not exist')).toEqual([
         ["load-table-missing", "error"],
      ]);
      // The check's own reads found the table: one the check file's compile
      // then found gone was mid-swap, never refused unconfirmed.
      expect(codes('relation "public.t" does not exist', false)).toEqual([
         ["load-check-incomplete", "warn"],
      ]);
      // An unreachable connection says nothing of the table.
      expect(
         codes("Error fetching schema for public.t: getaddrinfo ENOTFOUND db"),
      ).toEqual([["load-check-incomplete", "warn"]]);
      // A type check's own problem refuses.
      expect(
         declaredFindings(
            input,
            [{ code: "user-type-type-mismatch", message: "m" }],
            ["s"],
         ).map((f) => f.code),
      ).toEqual(["load-type-field-mismatch"]);
   });
});

describe("a declared check file's compile that throws", () => {
   it("has no problems of its own when it threw none, so its inputs are incomplete", () => {
      expect(thrownCheckProblems(new Error("worker lost"))).toBeUndefined();
      expect(
         thrownCheckProblems({
            problems: [{ severity: "warn", message: "w" }],
         }),
      ).toBeUndefined();
   });

   it("keeps the error problems it threw, with their lines", () => {
      expect(
         thrownCheckProblems({
            problems: [
               {
                  severity: "error",
                  code: "user-type-field-missing",
                  message: "m",
                  at: { range: { start: { line: 3 } } },
               },
               { severity: "warn", message: "w" },
            ],
         }),
      ).toEqual([{ code: "user-type-field-missing", message: "m", line: 3 }]);
   });
});

describe("a table read as missing is confirmed by a second read", () => {
   const MISSING = 'relation "public.t" does not exist';
   const far = () => performance.now() + 60_000;

   it("waits, reads it again, and refuses only when it is still missing", async () => {
      const live = new Map<string, LiveRelation>([
         ["gone", { error: MISSING }],
         ["swapped", { error: MISSING }],
         ["flaky", { error: MISSING }],
         ["fine", { schema: { fields: [] } }],
      ]);
      const asked: string[][] = [];
      const started = performance.now();
      let readAt = 0;
      await confirmMissing(
         live,
         async (keys) => {
            readAt = performance.now();
            asked.push([...keys].sort());
            return new Map<string, LiveRelation>([
               ["gone", { error: MISSING }],
               // A dbt create-or-replace: back by the second read.
               ["swapped", { schema: { fields: [{ name: "id" }] } }],
               ["flaky", { error: "getaddrinfo ENOTFOUND db.example.com" }],
            ]);
         },
         far(),
         50,
      );
      expect(asked).toEqual([["flaky", "gone", "swapped"]]);
      expect(readAt - started).toBeGreaterThanOrEqual(45);
      expect(affirmativeUnreadCode(live.get("gone")?.error)).toBe(
         "load-table-missing",
      );
      expect(live.get("gone")?.incomplete).toBeUndefined();
      expect(live.get("swapped")).toEqual({
         schema: { fields: [{ name: "id" }] },
      });
      expect(live.get("flaky")).toEqual({
         incomplete: ["structure"],
         error: MISSING,
      });
      expect(live.get("fine")).toEqual({ schema: { fields: [] } });
   });

   it("reads nothing again when nothing read as missing", async () => {
      let reads = 0;
      await confirmMissing(
         new Map<string, LiveRelation>([
            ["t", { error: "permission denied for table t" }],
         ]),
         async () => {
            reads++;
            return new Map();
         },
         far(),
         50,
      );
      expect(reads).toBe(0);
   });

   it("is incomplete, never refused, when the load's deadline leaves no time to confirm", async () => {
      const live = new Map<string, LiveRelation>([["t", { error: MISSING }]]);
      let reads = 0;
      await confirmMissing(
         live,
         async () => {
            reads++;
            return new Map();
         },
         performance.now() + 10,
         50,
      );
      expect(reads).toBe(0);
      expect(live.get("t")).toEqual({
         incomplete: ["structure"],
         error: MISSING,
      });
   });

   it("waits a few seconds by default, not a setting", () => {
      expect(MISSING_CONFIRM_DELAY_MS).toBeGreaterThanOrEqual(1_000);
      expect(MISSING_CONFIRM_DELAY_MS).toBeLessThanOrEqual(10_000);
   });
});
