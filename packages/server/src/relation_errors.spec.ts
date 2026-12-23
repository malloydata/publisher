// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   isContainerGone,
   isDuckDBRelationMissing,
   isMissingRelation,
   isReadTextFault,
   isTableAbsent,
   isTypeRejection,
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
         "ECONNREFUSED",
      ]) {
         expect({ message, gone: isContainerGone(new Error(message)) }).toEqual(
            { message, gone: false },
         );
      }
   });
});

// The messages are written from what is known of each driver and warehouse.
// They were not captured from live ones, so a pass here says what the rule
// does with these words, not that a warehouse uses them.
describe("isReadTextFault: whether a failed schema read is the package's fault", () => {
   const read = (message: string) => [
      isReadTextFault(message),
      // As Malloy reports an `.sql()` source's.
      isReadTextFault(`Invalid SQL, ${message}`),
   ];

   // An outage, a login, a grant, a quota, the connection's own set-up.
   it.each([
      "Error fetching schema for c.s.t: RESOURCE_DOES_NOT_EXIST: SQL warehouse 0123456789abcdef does not exist",
      "SQL warehouse 0123456789abcdef does not exist.",
      "AADSTS50034: The user account {EUII Hidden} does not exist in the contoso directory. To sign into this application, the account must be added to the directory.",
      "AADSTS700016: Application with identifier 'x' was not found in the directory 'contoso'.",
      "Host '10.0.0.1' is not allowed to connect to this MySQL server",
      "Too many connections",
      "SELECT command denied to user 'u'@'h' for table 't'",
      "Query execution was interrupted, maximum statement execution time exceeded",
      "Can't create/write to file '/tmp/x' (Errcode: 2 - No such file or directory)",
      "remaining connection slots are reserved for roles with the SUPERUSER attribute",
      'no pg_hba.conf entry for host "1.2.3.4", user "u", database "d", no encryption',
      'role "u" does not exist',
      "cannot execute CREATE VIEW in a read-only transaction",
      'IO Error: Unable to connect to Postgres at "host=h": root certificate file "/x/root.crt" does not exist',
      'IO Error: Unable to connect to Postgres at "dbname=d": connection to server on socket "/tmp/.s.PGSQL.5432" failed: No such file or directory',
      'IO Error: Unable to connect to Postgres at "host=h": connection to server at "h", port 5432 failed: Connection refused',
      "Tenant or user not found",
      "no such database: d",
      "The file at /k.json does not exist, or it is not a file. Error: ENOENT: no such file or directory, lstat '/k.json'",
      "Unable to read the credential file specified by the GOOGLE_APPLICATION_CREDENTIALS environment variable: The file at /k.json does not exist, or it is not a file.",
      "ENOENT: no such file or directory, open '/k.json'",
      "invalid_grant: Invalid grant: account not found",
      "Quota exceeded: Your project exceeded quota for free query bytes scanned.",
      "Access Denied: Table p:d.t: User does not have permission to query table p:d.t, or perhaps it does not exist.",
      "Access Denied: Dataset p:d: Permission bigquery.tables.get denied on dataset p:d (or it may not exist).",
      "Not found: Project my-billing-project",
      "Access Denied: Project p: User does not have bigquery.jobs.create permission in project p.",
      "Could not refresh access token: Unsuccessful response status code. Request failed with status code 500",
      "No active warehouse selected in the current session.  Select an active warehouse with the 'use warehouse' command.",
      "SQL compilation error: Cannot perform SELECT. This session does not have a current database. Call 'USE DATABASE', or use a qualified name.",
      "SQL compilation error:\nShared database is no longer available for use. It will need to be re-created if and when the publisher makes it available again.",
      "SQL access control error: Insufficient privileges to operate on table 'T'",
      "Warehouse 'W' cannot be resumed because resource monitor 'M' has exceeded its quota.",
      "Statement reached its statement or warehouse timeout of 10 second(s) and was canceled.",
      "User 'U' does not exist",
      "Login failed for user 'u'.",
      'Cannot open database "d" requested by the login. The login failed.',
      "Database 'd' on server 's' is not currently available.  Please retry the connection later.",
      "The SELECT permission was denied on the object 't', database 'd', schema 'dbo'.",
      "Access Denied: Cannot select from table c.s.t",
      "Trino server is still initializing",
      "Request failed with status code 401",
      'IO Error: Cannot open database "/x/wh.duckdb" in read-only mode: database does not exist',
      'Binder Error: Catalog "wh" does not exist!',
      'Catalog Error: Table with name t does not exist because schema "wh.main" does not exist',
      "Invalid Input Error: Your MotherDuck token has expired",
      "HTTP Error: HTTP GET error on 'https://b.s3.amazonaws.com/x.parquet' (HTTP 403)",
      "Out of Memory Error: failed to allocate",
      "socket hang up",
      "getaddrinfo ENOTFOUND db.example",
      // MySQL's session, in Publisher's words.
      "MySQL connection \"wh\" could not open a session: Unknown database 'd'",
      "MySQL connection \"wh\" could not set up its session, so the session was closed: Unknown database 'd'",
      "Failed to connect to MySQL database with parameters \"host=h\": Unknown database 'd'",
      "Service account x@p.iam.gserviceaccount.com does not exist",
      "Login 'reader' does not exist",
      'Catalog Error: Table with name t does not exist because catalog "wh" does not exist!',
      "Invalid Input Error: No magic bytes found at end of file 's3://b/x.parquet'",
      // Says nothing at all.
      "",
   ])("not the package's: %s", (message) => {
      expect(read(message)).toEqual([false, false]);
   });

   // A name that is not there, a broken data file, wrong SQL.
   it.each([
      'Invalid Input Error: Error when sniffing file "data/x.csv".\nIt was not possible to automatically detect the CSV Parsing dialect/types',
      "Invalid Input Error: No magic bytes found at end of file 'data/x.parquet'",
      'Invalid Input Error: Malformed JSON in file "data/x.json", at byte 1 in line 1',
      "Catalog Error: Scalar Function with name foo does not exist!",
      'Binder Error: Table "t" does not have a column named "x"',
      "Conversion Error: Could not convert string 'a' to INT32",
      "SQL compilation error:\nsyntax error line 1 at position 0 unexpected 'SELEC'.",
      "SQL compilation error:\nUnknown function FOO",
      "Syntax error: Expected end of input but got identifier at [1:1]",
      "Function not found: FOO at [1:8]",
      "Name zz not found inside t at [1:10]",
      'Table "t" must be qualified with a dataset (e.g. dataset.table).',
      "Not found: Dataset p:d was not found in location US",
      'column reference "id" is ambiguous',
      'missing FROM-clause entry for table "x"',
      'column "t.a" must appear in the GROUP BY clause or be used in an aggregate function',
      'column "zz" does not exist',
      "column t.zz does not exist",
      'syntax error at or near "selec"',
      'schema "x" does not exist',
      "Error: Table 'd.t' doesn't exist",
      "Error: You have an error in your SQL syntax; check the manual",
      "Error: Unknown column 'zz' in 'field list'",
      "Invalid object name 'dbo.t'.",
      "Table dbo.t not found",
      "'foo' is not a recognized built-in function name.",
      'The multi-part identifier "a.b" could not be bound.',
      "line 1:15: Table 'c.s.t' does not exist",
      "line 1:1: mismatched input 'selec'. Expecting: 'SELECT'",
      "line 1:8: Function 'foo' not registered",
      "line 1:8: Column 'zz' cannot be resolved",
      "[TABLE_OR_VIEW_NOT_FOUND] The table or view c.s.t cannot be found.",
      "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column with name zz cannot be resolved.",
      "[UNRESOLVED_ROUTINE] Cannot resolve routine foo on search path",
      "[PARSE_SYNTAX_ERROR] Syntax error at or near 'selec'.",
      'No connection named "nope" found in config',
      // As DuckDB 1.5 words a file too short, cut off, and not an Excel one.
      "Invalid Input Error: File 'data/x.parquet' too small to be a Parquet file",
      "Invalid Input Error: Footer length error in file 'data/x.parquet'",
      "IO Error: Failed to open zip for reading",
      // A statement's, not the session's.
      "Unknown database 'shop'",
      // Named with a word that, outside a name, says an identity.
      'relation "public.user" does not exist',
      "Table 'shop.account' doesn't exist",
      "Catalog Error: Table with name login does not exist!",
      "line 1:15: Table 'c.s.warehouse' does not exist",
      'Catalog Error: Table with name t does not exist because schema "s" does not exist',
   ])("the package's: %s", (message) => {
      expect(read(message)).toEqual([true, true]);
   });

   // A missing table and a lost grant share one message on each of these, so
   // neither answer is right for both. What the rule says of them today.
   it("reads a table that is missing or not granted as each warehouse words it", () => {
      expect(
         read("Error fetching schema for public.t: Unable to read schema."),
      ).toEqual([true, true]);
      expect(
         read(
            "SQL compilation error:\nObject 'DB.S.T' does not exist or not authorized.",
         ),
      ).toEqual([false, false]);
   });
});
