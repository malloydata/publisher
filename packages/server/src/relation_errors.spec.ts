// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   isContainerGone,
   isDuckDBCatalogMissing,
   isDuckDBSqlRefused,
   isDuckDBRelationMissing,
   isMissingRelation,
   isAccessDenied,
   isGone,
   isTableAbsent,
   isTypeRejection,
   missingTableName,
   startsInputRecheck,
} from "./relation_errors";

describe("isMissingRelation: a stored read's drift trigger and an input re-check's", () => {
   it("recognizes each warehouse's missing table or column, and nothing else", () => {
      for (const message of [
         'relation "public.orders" does not exist',
         'Binder Error: Referenced column "amount" not found',
         "Not found: Table my-proj:sales.orders was not found in location US",
         "Unrecognized name: amount at [1:8]",
         "SQL compilation error: invalid identifier 'AMOUNT'",
         "Catalog Error: Table with name orders does not exist!",
         "Unknown column 'amount' in 'field list'",
         // SQL Server, as sqlserver_describe.spec.ts:155 records it.
         "Invalid object name 'dbo.missing'.",
         "Invalid column name 'amount'.",
         // Databricks: database_swap.spec.ts:374, and its column form.
         "[TABLE_OR_VIEW_NOT_FOUND] The table or view `orders` cannot be found.",
         "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `amount` cannot be resolved.",
         // Trino.
         "line 1:15: Table 'hive.s.orders' does not exist",
         "line 1:8: Column 'amount' cannot be resolved",
         // BigQuery, as target_container_read.spec.ts:74 records it.
         "Not found: Dataset",
      ]) {
         expect(isMissingRelation(new Error(message))).toBe(true);
      }
      // Postgres's undefined_table and undefined_column, by code.
      for (const code of ["42P01", "42703"]) {
         expect(
            isMissingRelation(Object.assign(new Error("x"), { code })),
         ).toBe(true);
      }
      for (const message of [
         "permission denied for table orders",
         // A query's own mistakes, which the warehouse's binder rejects.
         "Catalog Error: Scalar Function with name nope_fn does not exist!",
         "Binder Error: No function matches the given name and argument types 'abs(STRING_LITERAL, INTEGER_LITERAL)'.",
      ]) {
         expect(isMissingRelation(new Error(message))).toBe(false);
      }
   });
});

describe("missingTableName: which table a query failed for the lack of", () => {
   it.each([
      [
         'Catalog Error: Table with name s_1 does not exist!\nDid you mean "other"?\n\nLINE 2: FROM lake.main.s_1',
         ["s_1"],
      ],
      ['relation "public.orders" does not exist', ["public", "orders"]],
      [
         "Not found: Table my-proj:sales.orders was not found in location US",
         ["my-proj", "sales", "orders"],
      ],
      [
         "SQL compilation error:\nObject 'DB.S.ORDERS' does not exist or not authorized.",
         ["DB", "S", "ORDERS"],
      ],
      ["Table 'sales.orders' doesn't exist", ["sales", "orders"]],
      [
         "line 1:15: Table 'hive.s.orders' does not exist",
         ["hive", "s", "orders"],
      ],
      ["Invalid object name 'dbo.missing'.", ["dbo", "missing"]],
      [
         "[TABLE_OR_VIEW_NOT_FOUND] The table or view `main`.`s`.`orders` cannot be found.",
         ["main", "s", "orders"],
      ],
   ])("%s", (message, name) => {
      expect(missingTableName(new Error(message))).toEqual(name);
   });

   it("says nothing where the error names no table", () => {
      for (const message of [
         'column "amount" does not exist',
         'Binder Error: Referenced column "amount" not found\nLINE 1: FROM s_1',
         "Catalog Error: Scalar Function with name nope_fn does not exist!",
         "permission denied for table orders",
      ]) {
         expect(missingTableName(new Error(message))).toBeUndefined();
      }
   });
});

describe("isTypeRejection: a query's type error, which also starts an input re-check", () => {
   it.each([
      [
         "DuckDB, an aggregate over a retyped column",
         "Binder Error: No function matches the given name and argument types 'sum(VARCHAR)'. You might need to add explicit type casts.",
      ],
      [
         "DuckDB, a comparison",
         "Binder Error: Cannot compare values of type VARCHAR and type INTEGER_LITERAL - an explicit cast is required",
      ],
      [
         "DuckDB, a cast of its values",
         "Conversion Error: Could not convert string 'a' to INT32 when casting from source column amount",
      ],
      ["Postgres, by message", "function sum(text) does not exist"],
      ["Postgres, an operator", "operator does not exist: text > integer"],
      [
         "BigQuery",
         "No matching signature for aggregate function SUM for argument types: STRING.",
      ],
      ["Snowflake", "Numeric value 'abc' is not recognized"],
   ])("%s", (_what, message) => {
      expect(isTypeRejection(new Error(message))).toBe(true);
      expect(startsInputRecheck(new Error(message))).toBe(true);
   });

   it("reads Postgres's SQLSTATE and Snowflake's sqlState", () => {
      for (const code of ["42883", "42804"]) {
         expect(isTypeRejection(Object.assign(new Error("x"), { code }))).toBe(
            true,
         );
      }
      expect(
         isTypeRejection(Object.assign(new Error("x"), { sqlState: "22018" })),
      ).toBe(true);
   });

   it("is not a failure that says nothing of a column's type", () => {
      for (const message of [
         "permission denied for table orders",
         "Catalog Error: Scalar Function with name nope_fn does not exist!",
         'Parser Error: syntax error at or near "FROM"',
         "getaddrinfo ENOTFOUND db.example.com",
         "Out of Memory Error: failed to allocate",
      ]) {
         expect(isTypeRejection(new Error(message))).toBe(false);
         expect(startsInputRecheck(new Error(message))).toBe(false);
      }
      // A missing column still starts one.
      expect(
         startsInputRecheck(
            new Error('Binder Error: Referenced column "amount" not found'),
         ),
      ).toBe(true);
   });
});

describe("isDuckDBRelationMissing: a DuckDB describe's missing relation", () => {
   it("reads DuckDB's missing table, and never a failed extension or a remote file's Not Found", () => {
      expect(
         isDuckDBRelationMissing(
            new Error("Catalog Error: Table with name t does not exist!"),
         ),
      ).toBe(true);
      for (const message of [
         "IO Error: Extension httpfs not found",
         "HTTP Error: HTTP GET error on 'https://x/y.parquet' (HTTP 404 Not Found)",
      ]) {
         expect(isDuckDBRelationMissing(new Error(message))).toBe(false);
      }
   });
});

describe("isTableAbsent: what the binding check refuses as load-table-missing", () => {
   // Each dialect's own form of one table not being there: still refused.
   it.each([
      ["DuckDB", "Catalog Error: Table with name orders does not exist!"],
      [
         "DuckDB, with a hint",
         'Catalog Error: Table with name gatd does not exist!\nDid you mean "materialized.gated"?',
      ],
      [
         "DuckDB, a local file",
         'IO Error: No files found that match the pattern "/tmp/gone.parquet"',
      ],
      [
         "DuckDB, a local file opened",
         'IO Error: Cannot open file "data/x.csv": No such file or directory',
      ],
      ["Postgres", 'relation "public.orders" does not exist'],
      [
         "Postgres, db-postgres's empty schema read",
         "Error fetching schema for public.t: Unable to read schema.",
      ],
      [
         "BigQuery",
         "Not found: Table proj:dataset.orders was not found in location US",
      ],
      ["MySQL", "Table 'shop.orders' doesn't exist"],
      ["SQLite", "no such table: orders"],
      ["SQL Server", "Invalid object name 'dbo.missing'."],
      ["SQL Server, as db-sqlserver words it", "Table dbo.missing not found"],
      [
         "SQL Server, as db-sqlserver words it, with the schema read's prefix",
         "Error fetching schema for dbo.missing: Table dbo.missing not found",
      ],
      [
         "Databricks",
         "Error fetching schema for main.s.orders: [TABLE_OR_VIEW_NOT_FOUND] The table or view `orders` cannot be found. Verify the spelling and correctness of the schema and catalog.",
      ],
      ["Trino", "line 1:15: Table 'hive.sales.orders' does not exist"],
   ])("%s: refused", (_dialect, message) => {
      expect(isTableAbsent(message)).toBe(true);
   });

   // A missing table whose name holds a word that, outside a name, says the
   // failure is not one table's: still refused, bare and with the schema
   // read's prefix.
   it.each([
      'relation "public.user_credentials" does not exist',
      'relation "analytics.downloads" does not exist',
      'relation "public.forbidden_words" does not exist',
      'relation "public.attach" does not exist',
      "Table 'db.credential_store' doesn't exist",
      "Not found: Table download-stats:ds.orders",
      'relation "public.unauthorized_logins" does not exist',
      "Catalog Error: Table with name ducklake_runs does not exist!",
      "Catalog Error: Table with name extension does not exist!",
      "Table 'shop.http_requests' doesn't exist",
      "Invalid object name 'dbo.extension'.",
      "[TABLE_OR_VIEW_NOT_FOUND] The table or view `main.s.http_unauthorized` cannot be found.",
      'IO Error: No files found that match the pattern "/data/downloads.csv"',
   ])("a table named with a trigger word: %s", (message) => {
      expect(isTableAbsent(message)).toBe(true);
      const name =
         /"([^"]+)"|'([^']+)'|`([^`]+)`|Table (\S+)|with name (\S+)/.exec(
            message,
         );
      const table = name?.slice(1).find((g) => g !== undefined) ?? "t";
      expect(
         isTableAbsent(`Error fetching schema for ${table}: ${message}`),
      ).toBe(true);
   });

   // Not a table: a column, or a function a `.sql()` calls.
   it.each([
      'column "amount" does not exist',
      "function nope_fn() does not exist",
      "function public.f(text, integer) does not exist",
      "Catalog Error: Scalar Function with name nope_fn does not exist!",
      "Catalog Error: Table Function with name read_nope does not exist!",
   ])("not a table: %s", (message) => {
      expect(isTableAbsent(message)).toBe(false);
   });

   // A failure that names a container, a grant, a credential, an extension,
   // a download or the connection says nothing of one table: never refused.
   it.each([
      // A shared role's revoke, at the table, schema and database level.
      [
         "Snowflake object",
         "SQL compilation error:\nObject 'DB.SCH.T' does not exist or not authorized.",
      ],
      [
         "Snowflake table",
         "SQL compilation error:\nTable 'SALES_DB.FINANCE.ORDERS' does not exist or not authorized.",
      ],
      [
         "Snowflake schema",
         "SQL compilation error:\nSchema 'SALES_DB.FINANCE' does not exist or not authorized.",
      ],
      [
         "Snowflake database",
         "SQL compilation error:\nDatabase 'DB' does not exist or not authorized.",
      ],
      [
         "Snowflake privileges",
         "SQL access control error: Insufficient privileges to operate on table 'T'",
      ],
      ["Postgres table grant", "permission denied for table t"],
      ["Postgres schema grant", "permission denied for schema analytics"],
      ["Postgres schema", 'schema "analytics" does not exist'],
      [
         "BigQuery table grant",
         "Access Denied: Table p:d.t: User does not have permission to query table p:d.t",
      ],
      ["BigQuery dataset", "Not found: Dataset proj:analytics"],
      [
         "BigQuery dataset, other location",
         "Not found: Dataset proj:analytics was not found in location EU",
      ],
      ["BigQuery project", "Not found: Project nope-123"],
      [
         "gRPC permission",
         "7 PERMISSION_DENIED: Permission denied on resource project p.",
      ],
      ["MySQL grant", "SELECT command denied to user 'u'@'h' for table 't'"],
      ["MySQL database", "Unknown database 'shop'"],
      [
         "SQL Server grant",
         "The SELECT permission was denied on the object 't'",
      ],
      [
         "SQL Server database",
         "Database 'shop' does not exist. Make sure that the name is entered correctly.",
      ],
      [
         "Databricks grant",
         "[INSUFFICIENT_PERMISSIONS] User does not have permission SELECT on table",
      ],
      [
         "Databricks schema",
         "[SCHEMA_NOT_FOUND] The schema `main.s` cannot be found.",
      ],
      [
         "Databricks catalog",
         "[NO_SUCH_CATALOG_EXCEPTION] Catalog 'x' was not found.",
      ],
      ["Trino schema", "line 1:15: Schema 'sales' does not exist"],
      ["Trino catalog", "line 1:15: Catalog 'hive' not found"],
      [
         "DuckDB schema",
         'Catalog Error: Table with name "s.t" does not exist because schema "s" does not exist.',
      ],
      [
         "DuckDB schema by name",
         "Catalog Error: Schema with name s does not exist!",
      ],
      [
         "DuckDB catalog",
         "Catalog Error: Catalog with name lake does not exist!",
      ],
      [
         "DuckDB extension",
         'IO Error: Extension "/root/.duckdb/extensions/v1.1/linux_amd64/httpfs.duckdb_extension" not found.',
      ],
      [
         "DuckDB extension download",
         'IO Error: Failed to download extension "httpfs" at URL "http://extensions.duckdb.org/x" (HTTP 404)',
      ],
      [
         "DuckDB credentials",
         "IO Error: Credentials not found for s3://bucket/x.parquet",
      ],
      [
         "DuckDB httpfs 404",
         "HTTP Error: HTTP GET error on 'https://x/y.parquet' (HTTP 404 Not Found)",
      ],
      [
         "DuckDB remote glob",
         'IO Error: No files found that match the pattern "s3://bucket/orders/*.parquet"',
      ],
      [
         "DuckLake catalog",
         'IO Error: Failed to attach DuckLake MetaData "lake": catalog not found',
      ],
      ["Postgres login", 'password authentication failed for user "reader"'],
      ["Postgres database", 'database "analytics" does not exist'],
      [
         "Snowflake warehouse",
         "The requested warehouse does not exist or not authorized.",
      ],
      ["unreachable", "getaddrinfo ENOTFOUND db.example.com"],
   ])("%s: not a missing table", (_what, message) => {
      expect(isTableAbsent(message)).toBe(false);
   });
});

describe("isContainerGone: a reclaim's drop whose dataset or schema is gone", () => {
   it("reads a definitive missing container", () => {
      for (const message of [
         "Not found: Dataset proj:analytics",
         "Catalog Error: Schema with name analytics does not exist!",
         'Catalog Error: Table with name "s.t" does not exist because schema "s" does not exist.',
         'ERROR: schema "analytics" does not exist',
         "Unknown database 'analytics'",
         "[SCHEMA_NOT_FOUND] The schema `analytics` cannot be found.",
      ]) {
         expect({ message, gone: isContainerGone(new Error(message)) }).toEqual(
            { message, gone: true },
         );
      }
   });

   it("never reads a permission, a missing table, or a transient failure", () => {
      for (const message of [
         "Schema 'ANALYTICS' does not exist or not authorized.",
         "Access Denied: Dataset proj:analytics: Permission denied",
         "Not found: Table proj:analytics.t was not found",
         "Connection reset by peer",
         // BigQuery's job location mismatch: the dataset may be there.
         "Not found: Dataset proj:analytics was not found in location US",
         // DuckDB's missing attach, not a database that is gone.
         "Catalog Error: Catalog with name lake does not exist!",
         // The same as DuckDB 2.0 words it, for a three-part name.
         'Catalog Error: Table with name "lake.s.t" does not exist because schema "lake.s" does not exist.',
         "ECONNREFUSED",
      ]) {
         expect({ message, gone: isContainerGone(new Error(message)) }).toEqual(
            { message, gone: false },
         );
      }
   });
});

describe("isDuckDBSqlRefused: an error of the SQL itself", () => {
   it.each([
      'Parser Error: syntax error at or near "WHERE"',
      "Binder Error: Deprecated lambda arrow (->) detected. Please transition to the new lambda syntax",
   ])("is one, wherever the SQL ran: %s", (message) => {
      expect(isDuckDBSqlRefused(message, true)).toBe(true);
      expect(isDuckDBSqlRefused(message, false)).toBe(true);
   });

   it.each([
      "Binder Error: No function matches the given name and argument types '~~(TIMESTAMP WITH TIME ZONE, STRING_LITERAL)'. You might need to add explicit type casts.",
      "Binder Error: Cannot compare values of type INTEGER and type INTEGER[] - an explicit cast is required",
      "Catalog Error: Table Function with name nofn does not exist!",
   ])("is one only of SQL that ran on DuckDB 1.x: %s", (message) => {
      expect(isDuckDBSqlRefused(message, true)).toBe(true);
      expect(isDuckDBSqlRefused(message, false)).toBe(false);
   });

   it.each([
      'Binder Error: Referenced column "c" not found in FROM clause!',
      'Binder Error: Catalog "c" does not exist!',
      "Catalog Error: Table with name t does not exist!",
      'Catalog Error: Scalar Function with name "st_point" is not in the catalog, but it exists in the spatial extension.',
      "IO Error: Permission denied",
      "HTTP Error: HTTP GET error (HTTP 403 Forbidden)",
      "Out of Memory Error: failed to allocate data",
   ])("may pass: %s", (message) => {
      expect(isDuckDBSqlRefused(message, true)).toBe(false);
   });
});

describe("isDuckDBCatalogMissing", () => {
   it("is not a missing relation, so it starts no input re-check", () => {
      const error = new Error(
         'Catalog Error: Table with name "lost.main.t" does not exist because schema "lost.main" does not exist.',
      );
      expect(isMissingRelation(error)).toBe(false);
      expect(startsInputRecheck(error)).toBe(false);
   });

   it("reads DuckDB 2.0's dotted schema as a missing catalog, and a bare one as a missing schema", () => {
      expect(
         isDuckDBCatalogMissing(
            'Catalog Error: Table with name "lost.main.t" does not exist because schema "lost.main" does not exist.',
         ),
      ).toBe(true);
      for (const message of [
         'Catalog Error: Table with name "nos.t" does not exist because schema "nos" does not exist.',
         "Catalog Error: Table with name t does not exist!",
         'Binder Error: Referenced column "x" not found in FROM clause!',
      ]) {
         expect(isDuckDBCatalogMissing(message)).toBe(false);
      }
   });
});

describe("isGone", () => {
   it("is true for an object that does not exist, in each database's words", () => {
      for (const message of [
         "Catalog Error: Table with name orders does not exist!",
         "Not found: Table p:d.t",
         "Not found: Dataset p:d",
         "SQL compilation error: Object 'D.S.T' does not exist or not authorized.",
         'schema "sales" does not exist',
         "[TABLE_OR_VIEW_NOT_FOUND] The table or view cannot be found",
         "Table 'db.t' doesn't exist",
         "Table 'warehouse.t' doesn't exist",
      ]) {
         expect(`${message}: ${isGone(message, "table")}`).toBe(
            `${message}: true`,
         );
      }
   });

   it("is false for the connection, the login, a right denied and what it does not know", () => {
      for (const message of [
         "Access Denied: Table p:d.t: User does not have permission to query table p:d.t, or perhaps it does not exist.",
         "permission denied for schema sales",
         "PERMISSION_DENIED: unable to impersonate: Permission 'iam.serviceAccounts.getAccessToken' denied on resource (or it may not exist).",
         "Access Denied: Cannot execute query",
         "Access Denied: User a cannot impersonate user b",
         "HTTP Error: HTTP GET error on 's3://b/x.parquet' (HTTP 403 Access Denied)",
         "Object does not exist, or operation cannot be performed.",
         "The SQL warehouse 12ab does not exist",
         'password authentication failed for user "u"',
         "Access denied for user 'u'@'h' (using password: YES)",
         'permission denied for database "d"',
         "Access Denied: Project p: User does not have bigquery.jobs.create permission in project p.",
         "Insufficient privileges to operate on warehouse 'W'",
         "The requested warehouse does not exist or not authorized.",
         "Not found: Dataset p:d was not found in location EU",
         "Authentication token has expired",
         "ECONNREFUSED",
         "canceling statement due to statement timeout",
         "Error fetching schema for public.t: sorry, too many clients already",
         "getaddrinfo ENOTFOUND db.example.com",
         "connect EHOSTUNREACH 10.0.0.5:5432",
         "connect ENETUNREACH 10.0.0.5:5432",
         "could not connect to server: Connection refused",
         "Connection terminated: connection closed",
         "rateLimitExceeded: Exceeded rate limits",
         "backendError: Backend error. Please try again.",
         "Snowflake request timed out",
         "Warehouse 'W' is resuming",
         "Login failed for user 'sa'.",
         'database "analytics" does not exist',
         "Role 'ANALYST' specified in the connect string does not exist or not authorized.",
         "The requested database does not exist or not authorized.",
         "PERMISSION_DENIED: User does not have CAN_USE on warehouse abc123.",
         "SELECT command denied to user 'u'@'h' for table 't'",
         "The SELECT permission was denied on the object 't'",
         "[INSUFFICIENT_PERMISSIONS] User does not have permission SELECT on table",
         "IO Error: Credentials not found for s3://bucket/x.parquet",
         'IO Error: Extension "x" not found.',
         "HTTP Error: HTTP GET error on 'https://x/y.parquet' (HTTP 404 Not Found)",
         "something this check has never seen",
      ]) {
         for (const read of ["table", "sql"] as const) {
            expect(`${message}: ${isGone(message, read)}`).toBe(
               `${message}: false`,
            );
         }
      }
   });
});

describe("isAccessDenied", () => {
   const error = (message: string, fields: object = {}) =>
      Object.assign(new Error(message), fields);

   it("goes by the driver's code where it keeps one", () => {
      for (const [fields, denied] of [
         [{ code: "42501" }, true],
         [{ code: "003001", sqlState: "42501" }, true],
         [{ code: 403, errors: [{ reason: "accessDenied" }] }, true],
         [{ number: 229 }, true],
         [{ code: "42P01" }, false],
         [{ code: "002003", sqlState: "02000" }, false],
         [{ code: 403, errors: [{ reason: "quotaExceeded" }] }, false],
         [{ number: 208 }, false],
      ] as const) {
         // Words that say the opposite of the code do not count.
         const message = denied ? "no" : "permission denied";
         expect({
            fields,
            denied: isAccessDenied(error(message, fields)),
         }).toEqual({ fields, denied });
      }
   });

   it("goes by the words of a driver that keeps no code", () => {
      expect(
         isAccessDenied(
            error("Error: SELECT command denied to user 'u'@'h' for table 't'"),
         ),
      ).toBe(true);
      expect(
         isAccessDenied(error("Access Denied: Cannot select from table x.y")),
      ).toBe(true);
      expect(isAccessDenied(error("line 1:1: mismatched input"))).toBe(false);
   });

   it("is false for the login, and for the right to run a statement", () => {
      for (const err of [
         error("Access denied for user 'u'@'h' (using password: YES)"),
         error(
            "PERMISSION_DENIED: unable to impersonate: Permission 'iam.serviceAccounts.getAccessToken' denied on resource (or it may not exist).",
         ),
         error("Access Denied: Cannot execute query"),
         error("Access Denied: User a cannot impersonate user b"),
         error("User does not have bigquery.jobs.create permission", {
            code: 403,
            errors: [{ reason: "accessDenied" }],
         }),
      ]) {
         expect(isAccessDenied(err)).toBe(false);
      }
   });
});
