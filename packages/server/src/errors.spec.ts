// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { isTransientDatabaseMessage } from "./transient_database_errors";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { describe, expect, it } from "bun:test";
import * as net from "net";
import {
   AccessDeniedError,
   SkillSetNotFoundError,
   WorkflowNotFoundError,
   BadRequestError,
   ConnectionAuthError,
   ConnectionError,
   ConnectionFailedError,
   ConnectionPoolExhaustedError,
   DatabaseBusyError,
   databaseBusyMarker,
   saysLoginRefused,
   databaseRefusedRead,
   noFreeDatabaseSessionMessage,
   InvalidArgumentError,
   MaterializationEligibilityError,
   TableOwnershipError,
   databaseAccessFailure,
   isConnectionFailure,
   isCredentialRejection,
   snowflakeObjectMissing,
   isSessionSetupFailure,
   isStatementDataRejection,
   markSessionSetupFailure,
   statementRejection,
   UnconfiguredConnectionError,
   TableNotFoundError,
   internalErrorToHttpError,
   ModelCompilationError,
   NotQueryableError,
   PackageVersionError,
   ManifestBindFailedError,
   ArchiveTooLargeError,
   PackageFetchFailedError,
   PayloadTooLargeError,
   QueryCompileError,
   ResponseUnserializableError,
   QueryTimeoutError,
   ServiceUnavailableError,
   AdmissionRefusedError,
   SkillNotFoundError,
} from "./errors";
import { snowflakeServerError } from "./test_helpers/fake_snowflake";
import { classifyToolError } from "./mcp/handler_utils";
import { classifyBuildError } from "./service/materialization/run/build_failure_class";

describe("internalErrorToHttpError", () => {
   // The control plane that routes to this server matches a
   // CONNECTION_POOL_EXHAUSTED message on "has no free database session"
   // (after the connection's name). Changing the wording breaks it: every
   // cause keeps the prefix.
   it("words every session-broker refusal from the prefix a control plane matches on", () => {
      for (const cause of [
         "queue_full",
         "cap",
         "breaker",
         "login_rate",
         "total",
      ] as const) {
         for (const waitedMs of [0, 10_000]) {
            const message = noFreeDatabaseSessionMessage({
               connection: "pg",
               class: "query",
               cap: 5,
               inUse: 5,
               waiting: 1,
               waitedMs,
               cause,
            });
            expect(
               message.startsWith(
                  "Connection 'pg' has no free database session",
               ),
            ).toBe(true);
         }
      }
   });

   it("words a login-rate or breaker refusal without a pool size, which its cap is not", () => {
      // A connection test's cap is the login burst, not a pool's size.
      const pool = {
         connection: "pg",
         class: "query" as const,
         catalogConnection: true as const,
         cap: 1,
         inUse: 0,
         waiting: 0,
         waitedMs: 0,
      };
      const rate = noFreeDatabaseSessionMessage({
         ...pool,
         cause: "login_rate",
      });
      expect(rate).toContain("login rate (sessions.loginsPerSecond");
      expect(rate).not.toContain("holds at most");
      const breaker = noFreeDatabaseSessionMessage({
         ...pool,
         cause: "breaker",
      });
      expect(breaker).toContain("cool-down");
      expect(breaker).not.toContain("holds at most");
   });

   it("answers the session broker's refusal 503 with Retry-After and its account of the wait", () => {
      const pool = {
         connection: "pg",
         class: "query" as const,
         catalogConnection: true as const,
         cap: 5,
         inUse: 5,
         waiting: 3,
         waitedMs: 10_000,
         cause: "cap" as const,
      };
      const answer = internalErrorToHttpError(
         ConnectionPoolExhaustedError.forSessions(pool),
         { log: false },
      );
      expect(answer.status).toBe(503);
      expect(answer.headers?.["Retry-After"]).toBeDefined();
      expect(answer.json.reason).toBe("CONNECTION_POOL_EXHAUSTED");
      expect(answer.json.pool).toEqual(pool);
      expect(answer.json.message).toContain(
         "Connection 'pg' has no free database session for a catalog read on its catalog connection",
      );
   });

   it("maps ConnectionAuthError to 424 with a fixed message and no driver text", () => {
      const { status, json } = internalErrorToHttpError(
         new ConnectionAuthError(
            'password authentication failed for user "analytics"',
         ),
      );
      expect(status).toBe(424);
      expect(json).toEqual({
         code: 424,
         message:
            "The database rejected the connection's credentials. Check the connection's user, password, key or token.",
         reason: "CONNECTION_AUTH_FAILED",
         retry: "none",
         scope: "all",
      });
   });

   it("maps SkillNotFoundError, WorkflowNotFoundError and SkillSetNotFoundError to 404", () => {
      for (const error of [
         new SkillNotFoundError("no skill"),
         new WorkflowNotFoundError("no workflow"),
         new SkillSetNotFoundError("no skill set"),
      ]) {
         const { status, json } = internalErrorToHttpError(error);
         expect(status).toBe(404);
         expect(json).toEqual({
            code: 404,
            message: error.message,
            retry: "none",
            scope: "all",
         });
      }
   });

   it("maps BadRequestError to 400", () => {
      const { status, json } = internalErrorToHttpError(
         new BadRequestError("bad input"),
      );
      expect(status).toBe(400);
      expect(json).toEqual({
         code: 400,
         message: "bad input",
         retry: "none",
         scope: "all",
      });
   });

   it("maps AccessDeniedError to 403 (authorize gate)", () => {
      const { status, json } = internalErrorToHttpError(
         new AccessDeniedError('Access denied for source "gated".'),
      );
      expect(status).toBe(403);
      expect(json).toEqual({
         code: 403,
         message: 'Access denied for source "gated".',
         reason: "ACCESS_DENIED",
         retry: "none",
         scope: "all",
      });
   });

   it("answers every gate 403 alike, a lock's and a row filter's", () => {
      const lock = internalErrorToHttpError(
         AccessDeniedError.forSource("gated", "lock"),
      );
      const filter = internalErrorToHttpError(
         AccessDeniedError.forSource("gated", "row_filter"),
      );
      expect(lock).toEqual(filter);
      expect(lock.json.reason).toBe("ACCESS_DENIED");
   });

   it("names a materialization refusal and its bounded reason on the 422", () => {
      const { status, json } = internalErrorToHttpError(
         new MaterializationEligibilityError({
            message: "refused",
            reason: "reads_given",
         }),
      );
      expect(status).toBe(422);
      expect(json).toEqual({
         code: 422,
         message: "refused",
         reason: "MATERIALIZATION_REFUSED",
         retry: "none",
         scope: "all",
         refusalReason: "reads_given",
      });
   });

   it("answers a build's table-ownership refusal 409, naming which", () => {
      expect(
         internalErrorToHttpError(
            new TableOwnershipError("table_owned_elsewhere", "held"),
         ).json,
      ).toEqual({
         code: 409,
         message: "held",
         reason: "TABLE_OWNED_ELSEWHERE",
         retry: "none",
         scope: "all",
      });
      expect(
         internalErrorToHttpError(
            new TableOwnershipError("table_ownership_unverified", "unknown"),
         ).json,
      ).toEqual({
         code: 409,
         message: "unknown",
         reason: "TABLE_OWNERSHIP_UNVERIFIED",
         retry: "none",
         scope: "all",
      });
   });

   it("maps NotQueryableError to 404 (explore boundary)", () => {
      const { status, json } = internalErrorToHttpError(
         new NotQueryableError('No queryable source "hidden".'),
      );
      expect(status).toBe(404);
      expect(json).toEqual({
         code: 404,
         message: 'No queryable source "hidden".',
         retry: "none",
         scope: "all",
      });
   });

   it("maps QueryCompileError to 400 carrying its problems, without the document URL", () => {
      const range = {
         start: { line: 1, character: 28 },
         end: { line: 1, character: 35 },
      };
      const { status, json } = internalErrorToHttpError(
         new QueryCompileError("line 2:29 Unknown function 'coutn'.", [
            {
               message: "Unknown function 'coutn'.",
               severity: "error",
               code: "function-not-found",
               data: null,
               at: { url: "internal://query/0f1e", range },
            },
            // A problem with no location (one the server's own addition to
            // the text produced) keeps its message and gains no `at`.
            {
               message: "'org_id' is not defined",
               severity: "error",
               code: "field-not-found",
            },
         ]),
      );
      expect(status).toBe(400);
      expect(json).toEqual({
         code: 400,
         message: "line 2:29 Unknown function 'coutn'.",
         retry: "none",
         scope: "all",
         problems: [
            {
               message: "Unknown function 'coutn'.",
               severity: "error",
               code: "function-not-found",
               at: { range },
            },
            {
               message: "'org_id' is not defined",
               severity: "error",
               code: "field-not-found",
            },
         ],
      });
   });

   it("maps ModelCompilationError to 424", () => {
      const { status, json } = internalErrorToHttpError(
         new ModelCompilationError({ message: "compile failed" }),
      );
      expect(status).toBe(424);
      expect(json).toEqual({
         code: 424,
         message: "compile failed",
         retry: "none",
         scope: "all",
      });
   });

   it("maps TableNotFoundError to 404 with a machine-readable reason", () => {
      const { status, json } = internalErrorToHttpError(
         new TableNotFoundError("Not found: Table proj:ds.missing"),
      );
      expect(status).toBe(404);
      expect(json).toEqual({
         code: 404,
         message: "Not found: Table proj:ds.missing",
         reason: "TABLE_NOT_FOUND",
         retry: "none",
         scope: "all",
      });
   });

   it("maps InvalidArgumentError to 400", () => {
      const { status, json } = internalErrorToHttpError(
         new InvalidArgumentError("Improper table path: sal"),
      );
      expect(status).toBe(400);
      expect(json).toEqual({
         code: 400,
         message: "Improper table path: sal",
         retry: "none",
         scope: "all",
      });
   });

   it("omits reason entirely on errors that carry none", () => {
      const { json } = internalErrorToHttpError(
         new ConnectionError("upstream broken"),
      );
      expect(json).not.toHaveProperty("reason");
   });

   it("maps ConnectionError to 502 (distinct from auth, still retryable) with a generic body", () => {
      const { status, json } = internalErrorToHttpError(
         new ConnectionError("upstream broken"),
      );
      expect(status).toBe(502);
      // The driver/connection detail is logged server-side, not echoed to the
      // client (a 502 message can name the internal host or leak a driver oracle).
      expect(json.code).toBe(502);
      expect(json.message).not.toContain("upstream broken");
   });

   it("maps ConnectionPoolExhaustedError to 503 CONNECTION_POOL_EXHAUSTED, never the server-wide ADMISSION_REFUSED", () => {
      const message =
         "Connection 'pg' has no free database session: this server opens at most 5 at a time for it, and none came free within 30 s. Retry once fewer queries are running on this connection.";
      const { status, json, headers } = internalErrorToHttpError(
         new ConnectionPoolExhaustedError(message),
      );
      expect(status).toBe(503);
      expect(json).toEqual({
         code: 503,
         message,
         reason: "CONNECTION_POOL_EXHAUSTED",
         retry: "same_target",
         scope: "copy",
      });
      expect(headers).toEqual({ "Retry-After": "5" });
   });

   it("maps a load stopped by this server's session cap to CONNECTION_POOL_EXHAUSTED, and by the database's own room to DATABASE_BUSY", () => {
      const reasonOf = (detail: string) => {
         const { status, json, headers } = internalErrorToHttpError(
            new DatabaseBusyError("pg", detail),
         );
         return [status, json.reason, headers];
      };
      const retry = { "Retry-After": "5" };
      expect(
         reasonOf(
            "Error fetching schema for public.t: Connection 'pg' has no free database session: this server opens at most 5 at a time for it, and none came free within 30 s. Retry once fewer queries are running on this connection.",
         ),
      ).toEqual([503, "CONNECTION_POOL_EXHAUSTED", retry]);
      expect(
         reasonOf("Error fetching schema for public.t: out of shared memory"),
      ).toEqual([503, "DATABASE_BUSY", retry]);
      expect(reasonOf("sorry, too many clients already")).toEqual([
         503,
         "DATABASE_BUSY",
         retry,
      ]);
   });

   it("falls through to 500 for unrecognized errors with a generic body", () => {
      const { status, json } = internalErrorToHttpError(new Error("boom"));
      expect(status).toBe(500);
      // An unrecognized internal error's message can carry a stack/path/SQL
      // fragment, so it is logged server-side and the client gets a generic body.
      expect(json.code).toBe(500);
      expect(json.message).not.toContain("boom");
   });

   it("maps PayloadTooLargeError to 413", () => {
      const { status, json } = internalErrorToHttpError(
         new PayloadTooLargeError(
            "Query returned more than 100000 rows; refine the query or raise PUBLISHER_MAX_QUERY_ROWS.",
         ),
      );
      expect(status).toBe(413);
      expect(json).toEqual({
         code: 413,
         message:
            "Query returned more than 100000 rows; refine the query or raise PUBLISHER_MAX_QUERY_ROWS.",
         retry: "none",
         scope: "all",
      });
   });

   it("maps ResponseUnserializableError to 413 as well, by inheritance", () => {
      // The subclass exists only so the MCP surface can drop the "raise the
      // cap" suggestion; REST must keep answering 413, not fall through to 500.
      const { status, json } = internalErrorToHttpError(
         new ResponseUnserializableError(
            "Query response could not be serialized: the 25356-row result is too large to turn into JSON (byte cap: 50000000). Project fewer columns, add a LIMIT, or filter wide values.",
         ),
      );
      expect(status).toBe(413);
      expect(json.code).toBe(413);
   });

   it("names both payload-size classes, so logs can tell them apart", () => {
      // A subclass that logs as its parent defeats the point of having one.
      expect(new PayloadTooLargeError("x").name).toBe("PayloadTooLargeError");
      expect(new ResponseUnserializableError("x").name).toBe(
         "ResponseUnserializableError",
      );
   });

   it("maps AdmissionRefusedError to 503 ADMISSION_REFUSED (load shedding / back-pressure)", () => {
      const { status, json, headers } = internalErrorToHttpError(
         new AdmissionRefusedError(
            "Pod at max concurrent queries (32); retry later.",
         ),
      );
      expect(status).toBe(503);
      expect(json).toEqual({
         code: 503,
         message: "Pod at max concurrent queries (32); retry later.",
         reason: "ADMISSION_REFUSED",
         retry: "same_target",
         scope: "copy",
      });
      expect(headers?.["Retry-After"]).toBeDefined();
   });

   it("maps a plain ServiceUnavailableError to 503 UNAVAILABLE, not an admission refusal", () => {
      const error = new ServiceUnavailableError(
         "Package-load worker pool unavailable: worker exited",
      );
      const { status, json, headers } = internalErrorToHttpError(error);
      expect(status).toBe(503);
      expect(json.reason).toBe("UNAVAILABLE");
      // Not a limit: no Retry-After, and no advice to raise one.
      expect(headers?.["Retry-After"]).toBeUndefined();
      expect(
         JSON.stringify(classifyToolError("op", "env/pkg", error).suggestions),
      ).not.toContain("raise the limit");
   });

   it("answers 500 for a manifest read of an Azure location when the server has no Azure identity, as a gs:// or s3:// read does with no credentials", async () => {
      const { CredentialUnavailableError } = await import("@azure/identity");
      const error = new ManifestBindFailedError(
         "https://acct.blob.core.windows.net/c/m.json",
         new CredentialUnavailableError("no identity"),
         false,
      );
      expect(internalErrorToHttpError(error, { log: false })).toMatchObject({
         status: 500,
         json: { reason: "MANIFEST_UNAVAILABLE" },
      });
   });

   it("sends Retry-After with a package location's 502, as a manifest's 503 does, and none with the 424", () => {
      const unreachable = internalErrorToHttpError(
         new PackageFetchFailedError("x", "unreachable"),
         { log: false },
      );
      expect(unreachable.status).toBe(502);
      expect(unreachable.headers).toEqual({ "Retry-After": "5" });
      const refused = internalErrorToHttpError(
         new PackageFetchFailedError("x", "refused"),
         { log: false },
      );
      expect(refused.status).toBe(424);
      expect(refused.headers?.["Retry-After"]).toBeUndefined();
   });

   it("advises raising a cap for a result cap, never for an archive's fixed limit", () => {
      const advice = (error: PayloadTooLargeError) =>
         JSON.stringify(classifyToolError("op", "env/pkg", error).suggestions);
      expect(advice(new PayloadTooLargeError("rows", "rows"))).toContain(
         "raise the configured cap",
      );
      expect(
         advice(
            new ArchiveTooLargeError(
               "it expands past 8 bytes (a fixed limit).",
            ),
         ),
      ).not.toContain("raise");
   });

   it("maps QueryTimeoutError to 504 (gateway timeout, distinct from 503 back-pressure)", () => {
      const { status, json } = internalErrorToHttpError(
         new QueryTimeoutError(
            "Query exceeded PUBLISHER_QUERY_TIMEOUT_MS (300000ms) and was aborted.",
         ),
      );
      expect(status).toBe(504);
      expect(json).toEqual({
         code: 504,
         message:
            "Query exceeded PUBLISHER_QUERY_TIMEOUT_MS (300000ms) and was aborted.",
         retry: "none",
         scope: "all",
      });
   });
});

describe("connection failure vs a rejected query", () => {
   it("maps ConnectionFailedError to 502 with reason CONNECTION_FAILED and no driver text", () => {
      const { status, json } = internalErrorToHttpError(
         new ConnectionFailedError("connect ECONNREFUSED 10.0.0.5:5432"),
      );
      expect(status).toBe(502);
      expect(json).toEqual({
         code: 502,
         message:
            "The database connection is down: the database could not be reached, so the query did not run.",
         reason: "CONNECTION_FAILED",
         retry: "same_target",
         scope: "all",
      });
   });

   it("maps UnconfiguredConnectionError to 424 with reason CONNECTION_NOT_FOUND", () => {
      const { status, json } = internalErrorToHttpError(
         new UnconfiguredConnectionError("bq_demo"),
      );
      expect(status).toBe(424);
      expect(json).toEqual({
         code: 424,
         message: 'No connection named "bq_demo" found in config',
         reason: "CONNECTION_NOT_FOUND",
         retry: "none",
         scope: "all",
      });
   });

   it("keeps the environment's connection names out of a query caller's 424", () => {
      const error = new UnconfiguredConnectionError("bq_demo", {
         known: ["warehouse", "finance_pg"],
      });
      // The author reads the list at the model line.
      expect(error.message).toContain('"warehouse", "finance_pg"');
      const { status, json } = internalErrorToHttpError(error);
      expect(status).toBe(424);
      expect(json.message).toBe(
         'No connection named "bq_demo" found in config',
      );
   });

   it("keeps a plain ConnectionError's 502 free of a reason", () => {
      // A statement the warehouse rejected on the sqlQuery route is also a
      // ConnectionError. It must not claim the database was unreachable.
      const { json } = internalErrorToHttpError(
         new ConnectionError("syntax error at or near SELEC"),
      );
      expect(json).toEqual({
         code: 502,
         message: "Upstream connection error.",
         retry: "none",
         scope: "all",
      });
   });
});

/** A port on loopback that nothing listens on. */
async function closedPort(): Promise<number> {
   const server = net.createServer();
   await new Promise<void>((resolve) =>
      server.listen(0, "127.0.0.1", () => resolve()),
   );
   const { port } = server.address() as net.AddressInfo;
   await new Promise((resolve) => server.close(resolve));
   return port;
}

describe("isConnectionFailure", () => {
   it("recognizes the error Malloy's Postgres driver raises for a closed port", async () => {
      // The real error, not a hand-built one: what reaches Publisher is
      // whatever @malloydata/db-postgres and node-pg actually throw.
      const connection = new PostgresConnection({
         name: "pg",
         host: "127.0.0.1",
         port: await closedPort(),
         username: "nobody",
         databaseName: "nothing",
      });
      const error = await connection.runSQL("SELECT 1").then(
         () => undefined,
         (e: unknown) => e,
      );
      await connection.close();
      expect(error).toBeInstanceOf(Error);
      expect(isConnectionFailure(error)).toBe(true);
   });

   it("recognizes Node's own socket error", async () => {
      const port = await closedPort();
      const error = await new Promise<unknown>((resolve) => {
         const socket = net.connect(port, "127.0.0.1");
         socket.on("error", resolve);
      });
      expect((error as NodeJS.ErrnoException).code).toBe("ECONNREFUSED");
      expect(isConnectionFailure(error)).toBe(true);
   });

   it("follows the cause chain, as Snowflake and Malloy's MySQL driver wrap it", () => {
      const socket = Object.assign(
         new Error("connect ETIMEDOUT 10.0.0.5:443"),
         {
            code: "ETIMEDOUT",
         },
      );
      const wrapped = new Error("Network error. Could not reach Snowflake.", {
         cause: socket,
      });
      expect(isConnectionFailure(wrapped)).toBe(true);
   });

   it("recognizes tedious's unreachable-server codes, as mssql rewraps them", () => {
      // tedious raises a refused or cut TCP connect as ESOCKET, a connect
      // timeout as ETIMEOUT and a failed SQL Browser lookup as EINSTLOOKUP;
      // the mssql pool copies the code onto its own ConnectionError.
      for (const code of ["ESOCKET", "ETIMEOUT", "EINSTLOOKUP"]) {
         const error = Object.assign(
            new Error("Failed to connect to db.example:1433 in 15000ms"),
            { code, name: "ConnectionError" },
         );
         expect(isConnectionFailure(error)).toBe(true);
         expect(isCredentialRejection(error)).toBe(false);
      }
      // A connection cut while a query ran reaches the caller as mssql's
      // RequestError, still carrying ESOCKET.
      expect(
         isConnectionFailure(
            Object.assign(new Error("Connection lost - read ECONNRESET"), {
               code: "ESOCKET",
               name: "RequestError",
            }),
         ),
      ).toBe(true);
   });

   it("does not read a SQL Server request timeout as a server that is down", () => {
      // tedious's ETIMEOUT on a RequestError is a query that outran
      // requestTimeoutMs; the server was reached and ran it. Answering it as
      // unreachable would tell the caller to retry the slow query.
      const error = Object.assign(
         new Error("Timeout: Request failed to complete in 600000ms"),
         { code: "ETIMEOUT", name: "RequestError" },
      );
      expect(isConnectionFailure(error)).toBe(false);
      expect(databaseAccessFailure(error)).toBeUndefined();
   });

   /**
    * The chain the driver produces, as measured under Bun against a SQL
    * Server with a self-signed certificate: mssql's ConnectionError carries
    * tedious's code and keeps tedious's error on `originalError`, not
    * `cause`; tedious's error carries Node's TLS error on `cause`.
    */
   function mssqlWrapped(
      code: string,
      message: string,
      inner?: Error,
      name = "ConnectionError",
   ): Error {
      const tedious = Object.assign(new Error(message, { cause: inner }), {
         code,
      });
      const mssql = Object.assign(new Error(message), { code, name });
      Object.defineProperty(mssql, "originalError", {
         enumerable: true,
         value: tedious,
      });
      return mssql;
   }

   it("does not read a SQL Server certificate the client cannot verify as a server that is down", () => {
      // With encrypt on and trustServerCertificate off, a self-signed
      // certificate fails the TLS handshake; tedious words it as an ESOCKET
      // whose cause is Node's TLS error. A retry cannot fix it.
      const tls = Object.assign(new Error("self signed certificate"), {
         code: "DEPTH_ZERO_SELF_SIGNED_CERT",
      });
      const error = mssqlWrapped(
         "ESOCKET",
         "Failed to connect to db.example:1433 - self signed certificate",
         tls,
      );
      // The outer error has no `cause`: the walk has to follow originalError
      // to find the certificate, which is what this pins.
      expect(error.cause).toBeUndefined();
      expect(isConnectionFailure(error)).toBe(false);
      expect(databaseAccessFailure(error)).toBeUndefined();
   });

   it("still reads an mssql-wrapped refused connect as unreachable", () => {
      const refused = Object.assign(
         new Error("connect ECONNREFUSED 127.0.0.1:1"),
         { code: "ECONNREFUSED" },
      );
      expect(
         isConnectionFailure(
            mssqlWrapped(
               "ESOCKET",
               "Failed to connect to 127.0.0.1:1 - Could not connect (sequence)",
               refused,
            ),
         ),
      ).toBe(true);
   });

   it("recognizes tedious's unreachable wording when only the text survives", () => {
      // The SQL Server connector's table lookup returns a failure as text with
      // the code dropped.
      for (const message of [
         "Failed to connect to 127.0.0.1:1 - Could not connect (sequence)",
         "Failed to connect to db.example:1433 in 15000ms",
         "Failed to connect to db.example:1433 (redirected from gw.example:1433) - connect ECONNRESET",
      ]) {
         expect(isConnectionFailure(new Error(message))).toBe(true);
      }
      // A certificate failure in the same wording is config, not unreachable.
      for (const message of [
         "Failed to connect to db.example:1433 - self signed certificate",
         "Failed to connect to db.example:1433 - unable to verify the first certificate",
         "Failed to connect to db.example:1433 - Hostname/IP does not match certificate's altnames: IP: 10.0.0.5 is not in the cert's list: ",
      ]) {
         expect(isConnectionFailure(new Error(message))).toBe(false);
      }
   });

   it("recognizes DuckDB's wording for a DuckLake catalog whose Postgres is away, and no other fault of its login", () => {
      const at = 'Unable to connect to Postgres at "host=h port=5 dbname=c": ';
      const server = 'connection to server at "h" (10.0.0.1), port 5 failed: ';
      const attach = `IO Error: Failed to attach DuckLake MetaData "__ducklake_metadata_lake" at path + "postgres:host=h port=5 dbname=c"${at}${server}`;
      const refusedFirst = `${attach}Connection refused\n\tIs the server running on that host and accepting TCP/IP connections?\nconnection to server at "h" (10.0.0.2), port 5 failed: `;
      for (const message of [
         `${refusedFirst}Connection refused\n`,
         `${attach}Connection refused\n\tIs the server running on that host and accepting TCP/IP connections?\n`,
         `${attach}FATAL:  the database system is starting up\n`,
         `IO Error: Failed to query most recent snapshot for DuckLake: ${at}${server}Connection refused\n`,
         `IO Error: ${at}${server}timeout expired\n`,
      ]) {
         expect(isConnectionFailure(new Error(message))).toBe(true);
         expect(classifyBuildError(new Error(message))).toBe(true);
      }
      for (const message of [
         `${refusedFirst}FATAL:  password authentication failed for user "u"\n`,
         `${refusedFirst}FATAL:  database "c" does not exist\n`,
         `${attach}FATAL:  password authentication failed for user "u"\n`,
         `${attach}FATAL:  database "c" does not exist\n`,
         `${attach}SSL error: certificate verify failed\n`,
         `IO Error: ${at}could not translate host name "h" to address: nodename nor servname provided, or not known\n`,
         // A value a statement quotes is not the driver's reason.
         "Conversion Error: Could not convert string 'failed: Connection refused' to INT32",
      ]) {
         expect(isConnectionFailure(new Error(message))).toBe(false);
      }
   });

   it("recognizes a Postgres connection SQLSTATE and a server shutdown", () => {
      // node-pg puts the SQLSTATE in `code`.
      for (const code of ["08006", "08001", "57P01"]) {
         const error = Object.assign(new Error("server gone"), { code });
         expect(isConnectionFailure(error)).toBe(true);
      }
   });

   it("does not read a mysql2 handshake config fault as a connection failure, though it is fatal", () => {
      // mysql2 marks every handshake error fatal. These fail the same way on
      // every retry, so they are not the 502 that says a retry can succeed.
      for (const code of [
         "ER_BAD_DB_ERROR",
         "ER_NOT_SUPPORTED_AUTH_MODE",
         "AUTH_SWITCH_PLUGIN_ERROR",
         "MYSQL_CLEAR_PASSWORD_NOT_ENABLED",
         "HANDSHAKE_NO_SSL_SUPPORT",
         "HANDSHAKE_SSL_ERROR",
      ]) {
         const error = Object.assign(new Error("handshake failed"), {
            code,
            fatal: true,
         });
         expect(isConnectionFailure(error)).toBe(false);
      }
   });

   it("still reads a transient fatal mysql2 error as a connection failure", () => {
      // Too many connections, or a server shutting down: a retry can succeed.
      for (const code of ["ER_CON_COUNT_ERROR", "ER_SERVER_SHUTDOWN"]) {
         const error = Object.assign(new Error("handshake failed"), {
            code,
            fatal: true,
         });
         expect(isConnectionFailure(error)).toBe(true);
      }
   });

   it("reads a transient DNS failure as a connection failure, but not a host that does not resolve", () => {
      const transient = Object.assign(
         new Error("getaddrinfo EAI_AGAIN db.internal"),
         { code: "EAI_AGAIN" },
      );
      expect(isConnectionFailure(transient)).toBe(true);
      // ENOTFOUND is almost always a wrong host in the config: a retry fails
      // the same way. Checked by code and by the code-less message alike.
      const wrongHost = Object.assign(
         new Error("getaddrinfo ENOTFOUND db.internal"),
         { code: "ENOTFOUND" },
      );
      expect(isConnectionFailure(wrongHost)).toBe(false);
      expect(
         isConnectionFailure(
            new Error("Error: getaddrinfo ENOTFOUND db.internal"),
         ),
      ).toBe(false);
   });

   it("recognizes mysql2's fatal flag on a bare driver error", () => {
      // mysql2 sets `fatal: true` on the closed-state error and gives it no
      // code (lib/base/connection.js, _addCommandClosedState).
      const driver = Object.assign(
         new Error("Can't add new command when connection is in closed state"),
         { fatal: true },
      );
      expect(isConnectionFailure(driver)).toBe(true);
   });

   it("recognizes a lost MySQL connection after Malloy's driver drops its code", () => {
      // @malloydata/db-mysql rethrows a query error as `new Error(e)`: the text
      // survives, prefixed "Error: ", and `code` and `fatal` do not. The first
      // two messages are what it threw against MySQL 8.4 for a connection
      // KILLed between queries and during one; the third is a socket error,
      // which Node words as `<syscall> <CODE>`.
      for (const driverMessage of [
         "Can't add new command when connection is in closed state",
         "Connection lost: The server closed the connection.",
         "read ECONNRESET",
      ]) {
         const wrapped = new Error(String(new Error(driverMessage)));
         expect(wrapped.message).toBe(`Error: ${driverMessage}`);
         expect(isConnectionFailure(wrapped)).toBe(true);
      }
   });

   it("recognizes node-pg's codeless lost connection", () => {
      expect(
         isConnectionFailure(new Error("Connection terminated unexpectedly")),
      ).toBe(true);
   });

   it("does not take a query the database rejected for a connection failure", async () => {
      // A real DuckDB rejection: what a bad query actually throws.
      const duckdb = new DuckDBConnection("duckdb", ":memory:");
      const error = await duckdb.runSQL("SELECT CAST('x' AS INTEGER)").then(
         () => undefined,
         (e: unknown) => e,
      );
      await duckdb.close();
      expect(error).toBeInstanceOf(Error);
      expect(isConnectionFailure(error)).toBe(false);
   });

   it("does not match a Postgres SQLSTATE outside the connection classes", () => {
      // 22012 division_by_zero, 42P01 undefined_table, 28P01 bad password.
      for (const code of ["22012", "42P01", "28P01"]) {
         const error = Object.assign(new Error("rejected"), { code });
         expect(isConnectionFailure(error)).toBe(false);
      }
   });

   it("does not match a codeless message that only quotes a signature", () => {
      // A row value or literal echoed back inside a longer message.
      for (const message of [
         'invalid input syntax for type integer: "Connection terminated unexpectedly"',
         "Table 'connect ECONNREFUSED' does not exist",
         "Unknown field econnrefused in output space",
         "Query execution failed: Error: Connection lost: The server closed the connection.",
         "Error: Unknown column 'read ECONNRESET' in 'field list'",
      ]) {
         expect(isConnectionFailure(new Error(message))).toBe(false);
      }
   });

   it("is false for a thrown non-Error", () => {
      expect(isConnectionFailure("connect ECONNREFUSED")).toBe(false);
      expect(isConnectionFailure(undefined)).toBe(false);
   });
});

describe("isCredentialRejection", () => {
   // Each shape is what the driver raised when measured: Postgres 16 and
   // MySQL 8.4 with a wrong password, through Publisher's connection builder.
   const postgres = Object.assign(
      new Error('password authentication failed for user "postgres"'),
      { code: "28P01" },
   );
   const mysql = Object.assign(
      new Error(
         "Access denied for user 'root'@'192.168.215.1' (using password: YES)",
      ),
      { code: "ER_ACCESS_DENIED_ERROR", fatal: true },
   );

   // tedious: every login the server refuses is an ELOGIN carrying the
   // server's own message; a wrong password is its 18456.
   // As the driver produces it: mssql's ConnectionError copies the code and
   // keeps tedious's error on originalError.
   const sqlserver = Object.assign(new Error("Login failed for user 'sa'."), {
      code: "ELOGIN",
      name: "ConnectionError",
   });
   Object.defineProperty(sqlserver, "originalError", {
      enumerable: true,
      value: Object.assign(new Error("Login failed for user 'sa'."), {
         code: "ELOGIN",
      }),
   });

   it("recognizes a rejected login from Postgres, MySQL, SQL Server, Snowflake and BigQuery", () => {
      expect(isCredentialRejection(postgres)).toBe(true);
      expect(isCredentialRejection(mysql)).toBe(true);
      expect(isCredentialRejection(sqlserver)).toBe(true);
      expect(isConnectionFailure(sqlserver)).toBe(false);
      expect(databaseAccessFailure(sqlserver)).toBeInstanceOf(
         ConnectionAuthError,
      );
      // Snowflake's key-pair failure, as staging logged it, with its code.
      expect(
         isCredentialRejection(
            Object.assign(new Error("JWT token is invalid."), {
               code: "390144",
            }),
         ),
      ).toBe(true);
      const bigquery = new Error("invalid_grant");
      bigquery.name = "BigQueryAuthenticationError";
      expect(isCredentialRejection(bigquery)).toBe(true);
   });

   it("recognizes a refused Microsoft Entra sign-in from SQL Server", () => {
      // As mssql produces it against a Fabric endpoint with a wrong client
      // secret: no code on the ConnectionError, and tedious's AggregateError
      // on originalError holding EFEDAUTH and the identity platform's error.
      const entra = Object.assign(
         new Error("Security token could not be authenticated or authorized."),
         { name: "ConnectionError" },
      );
      Object.defineProperty(entra, "originalError", {
         enumerable: true,
         value: new AggregateError([
            Object.assign(
               new Error(
                  "Security token could not be authenticated or authorized.",
               ),
               { code: "EFEDAUTH" },
            ),
            Object.assign(new Error("AADSTS7000215: Invalid client secret"), {
               name: "AuthenticationRequiredError",
            }),
         ]),
      });
      expect(isCredentialRejection(entra)).toBe(true);
      expect(isConnectionFailure(entra)).toBe(false);
   });

   it("follows the cause chain that schema listing wraps it in", () => {
      // db_utils rethrows "Failed to get schemas ..." with the driver error as
      // cause; the Snowflake 500 on staging was this shape without the cause.
      const wrapped = new Error(
         "Failed to get schemas for Snowflake connection sftest: JWT token is invalid.",
         {
            cause: Object.assign(new Error("JWT token is invalid."), {
               code: "390144",
            }),
         },
      );
      expect(isCredentialRejection(wrapped)).toBe(true);
   });

   it("is not a connection failure's job: a MySQL login is fatal but answers as credentials", () => {
      // Fatal, but its ER_ code names a config fault, not a server that is down.
      expect(isConnectionFailure(mysql)).toBe(false);
      expect(databaseAccessFailure(mysql)).toBeInstanceOf(ConnectionAuthError);
      expect(databaseAccessFailure(postgres)).toBeInstanceOf(
         ConnectionAuthError,
      );
   });

   it("leaves a statement-level permission error alone", () => {
      // 42501 insufficient_privilege: logged in fine, not allowed to read the
      // table. That is the query's problem, not the connection's.
      const denied = Object.assign(new Error("permission denied for table x"), {
         code: "42501",
      });
      expect(isCredentialRejection(denied)).toBe(false);
      expect(databaseAccessFailure(denied)).toBeUndefined();
   });
});

describe("PackageVersionError", () => {
   it("answers each reason with its status and carries the reason", () => {
      const expected = {
         PACKAGE_VERSION_MISSING: 400,
         PACKAGE_VERSION_INVALID: 400,
         VERSION_ID_INVALID: 400,
         VERSION_NOT_FOUND: 404,
         VERSION_CONFLICT: 409,
         PACKAGE_IS_VERSIONED: 409,
         VERSION_IS_LATEST: 409,
         VERSION_IS_LAST_ACTIVE: 409,
         VERSION_BUILDING: 409,
         VERSION_NOT_LATEST: 409,
         VERSION_ARCHIVED: 410,
      } as const;
      for (const [name, status] of Object.entries(expected)) {
         const reason = name as keyof typeof expected;
         const answer = internalErrorToHttpError(
            new PackageVersionError(reason, `refused: ${reason}`),
            { log: false },
         );
         expect(answer).toEqual({
            status,
            json: {
               code: status,
               message: `refused: ${reason}`,
               reason,
               retry:
                  reason === "VERSION_BUILDING"
                     ? "same_target"
                     : reason === "VERSION_NOT_FOUND"
                       ? "other_replica"
                       : "none",
               scope: reason === "VERSION_NOT_FOUND" ? "copy" : "all",
            },
         });
      }
   });
});

describe("statementRejection", () => {
   // The shape node-pg raises: a DatabaseError whose `code` is the SQLSTATE.
   // Message verbatim from prod 2026-10-13, when a customer dropped a column
   // their model's sql source still selected and the recompile loop answered
   // 502 once a minute until the router paged.
   const column = Object.assign(
      new Error('column "sundance_name" does not exist'),
      { code: "42703" },
   );

   it("answers a statement Postgres rejected as a 400 carrying the driver's message", () => {
      const classified = statementRejection(column);
      expect(classified).toBeInstanceOf(InvalidArgumentError);
      expect(internalErrorToHttpError(classified!)).toEqual({
         status: 400,
         json: {
            code: 400,
            message: 'column "sundance_name" does not exist',
            retry: "none",
            scope: "all",
         },
      });
   });

   it("covers the codes a SELECT the caller wrote can produce, not one code", () => {
      for (const [code, message] of [
         ["42601", 'syntax error at or near "FORM"'],
         ["42883", "function nope(integer) does not exist"],
         ["42702", 'column reference "id" is ambiguous'],
         ["42804", "argument of WHERE must be type boolean, not type integer"],
         ["42846", "cannot cast type bytea to integer"],
         ["42803", 'column "s.kind" must appear in the GROUP BY clause'],
         ["42704", 'type "intger" does not exist'],
         ["42701", 'column "a" specified more than once'],
      ]) {
         expect(
            statementRejection(Object.assign(new Error(message), { code })),
         ).toBeInstanceOf(InvalidArgumentError);
      }
   });

   it("leaves 42501 insufficient_privilege where it was: the grants are the connection's, not the statement's", () => {
      // A role without CONNECT fails session startup with 42501 before any
      // caller SQL runs, and a table the connection's user may not read is
      // fixed by a GRANT the caller cannot issue. Both answered 502 before
      // and still do, so a connection that stopped working keeps paging.
      for (const error of [
         Object.assign(new Error('permission denied for database "pw"'), {
            code: "42501",
            severity: "FATAL",
         }),
         Object.assign(new Error("permission denied for table spaces"), {
            code: "42501",
            severity: "ERROR",
         }),
      ]) {
         expect(statementRejection(error)).toBeUndefined();
      }
   });

   it("skips anything Postgres marks FATAL, whatever the code", () => {
      // FATAL ends the session; it is raised at startup or by the server,
      // never by the caller's SELECT, so the code on it is not the
      // statement's.
      expect(
         statementRejection(
            Object.assign(new Error("terminating connection"), {
               code: "42601",
               severity: "FATAL",
            }),
         ),
      ).toBeUndefined();
   });

   it("leaves the class-42 codes a SELECT cannot produce alone", () => {
      // DDL rejections (a duplicate table, an invalid definition) and the
      // generic 42000: an admin's setupSQL could raise these on the same
      // client before the caller's statement, so they stay a fault.
      for (const code of ["42000", "42P07", "42710", "42P16"]) {
         expect(
            statementRejection(
               Object.assign(new Error("some DDL rejection"), { code }),
            ),
         ).toBeUndefined();
      }
   });

   it("answers a table the statement names but the database lacks as TABLE_NOT_FOUND", () => {
      // The router retries a plain 404 on another worker; the reason stops it.
      const missing = Object.assign(
         new Error('relation "public.spaces" does not exist'),
         { code: "42P01" },
      );
      const classified = statementRejection(missing);
      expect(classified).toBeInstanceOf(TableNotFoundError);
      expect(internalErrorToHttpError(classified!).status).toBe(404);
   });

   it("answers a 42P01 whose relation exists -- a missing FROM-clause alias -- as a 400, not a missing table", () => {
      // Postgres raises undefined_table for `SELECT x.id FROM spaces AS s`
      // too. A 404 with TABLE_NOT_FOUND would tell the router a physical
      // table is absent; only the "relation ... does not exist" wording
      // means that.
      const alias = Object.assign(
         new Error('missing FROM-clause entry for table "x"'),
         { code: "42P01" },
      );
      const classified = statementRejection(alias);
      expect(classified).toBeInstanceOf(InvalidArgumentError);
      expect(classified).not.toBeInstanceOf(TableNotFoundError);
      expect(internalErrorToHttpError(classified!).status).toBe(400);
   });

   it("follows the cause chain a wrapper puts it behind, and keeps Postgres's sentence", () => {
      // The 400 carries the message of the error that carried the SQLSTATE,
      // not the wrapper's: "Failed to run SQL" tells the caller nothing, and
      // the wrapper's text was never vetted to name nothing internal.
      const wrapped = new Error("Failed to run SQL", { cause: column });
      expect(statementRejection(wrapped)).toBeInstanceOf(InvalidArgumentError);
      expect(statementRejection(wrapped)!.message).toBe(
         'column "sundance_name" does not exist',
      );
   });

   it("#2664: leaves an error a session's setup raised to the 502, whatever its SQLSTATE", () => {
      // Setup runs on the same session just before the caller's statement:
      // a connection's setupSQL, its lane settings. Its failure is the
      // connection's, even when it carries a code the caller's SELECT could
      // also raise.
      for (const [code, message] of [
         ["42601", 'syntax error at or near "SETT"'],
         ["42704", 'unrecognized configuration parameter "nope"'],
         ["22P02", 'invalid input syntax for type integer: "n/a"'],
      ]) {
         const setup = markSessionSetupFailure(
            Object.assign(new Error(message), { code, severity: "ERROR" }),
         );
         expect([code, statementRejection(setup)]).toEqual([code, undefined]);
         // Behind a wrapper, as a driver's "Failed to run SQL" puts it.
         const wrapped = new Error("Failed to run SQL", { cause: setup });
         expect(isSessionSetupFailure(wrapped)).toBe(true);
         expect([code, statementRejection(wrapped)]).toEqual([code, undefined]);
         // The same code from the statement itself is still the caller's.
         expect([
            code,
            statementRejection(
               Object.assign(new Error(message), { code, severity: "ERROR" }),
            ),
         ]).toEqual([code, expect.any(InvalidArgumentError)]);
      }
      // A thrown string cannot be marked, and is returned as it was.
      expect(markSessionSetupFailure("refused")).toBe("refused");
      expect(isSessionSetupFailure("refused")).toBe(false);
      // Nor can a frozen error, which is returned as it was, not thrown over.
      const frozen = Object.freeze(new Error("frozen"));
      expect(markSessionSetupFailure(frozen)).toBe(frozen);
      expect(isSessionSetupFailure(frozen)).toBe(false);
      // Marking a second time is harmless.
      const twice = markSessionSetupFailure(
         markSessionSetupFailure(new Error("twice")),
      );
      expect(isSessionSetupFailure(twice)).toBe(true);
   });

   it("#18: answers a statement BigQuery rejected (reason invalidQuery) as a 400 with its message, a reserved word as an alias included", () => {
      // The shape @google-cloud/bigquery raises: an ApiError with `code` 400
      // and the job's `errors`, each with a `reason`.
      const bigQuery = (message: string, reason: string, code = 400) =>
         Object.assign(new Error(message), {
            code,
            errors: [{ reason, message, location: "query" }],
         });
      for (const message of [
         "Syntax error: Expected end of input but got keyword FORM at [1:10]",
         "Syntax error: Unexpected keyword ALL at [1:20]",
         "Unrecognized name: nope at [1:8]",
      ]) {
         const classified = statementRejection(
            new Error("Failed to run SQL", {
               cause: bigQuery(message, "invalidQuery"),
            }),
         );
         expect(classified).toBeInstanceOf(InvalidArgumentError);
         expect(internalErrorToHttpError(classified!)).toEqual({
            status: 400,
            json: { code: 400, message, retry: "none", scope: "all" },
         });
      }
      // Its other reasons are the connection's or the project's: they keep
      // their status.
      for (const reason of ["accessDenied", "notFound", "quotaExceeded"]) {
         expect(
            statementRejection(bigQuery("refused", reason, 403)),
         ).toBeUndefined();
      }
   });

   it("leaves the connection's failures, and anything without a SQLSTATE, alone", () => {
      // Login (class 28) and transport (class 08) are the connection's, and
      // are answered by databaseAccessFailure. A codeless error and a code that
      // is not a SQLSTATE at all say nothing about the statement.
      for (const error of [
         Object.assign(new Error("password authentication failed"), {
            code: "28P01",
         }),
         Object.assign(new Error("terminating connection"), {
            code: "08006",
         }),
         Object.assign(new Error("connect ECONNREFUSED"), {
            code: "ECONNREFUSED",
         }),
         new Error('column "x" does not exist'),
         "a thrown string",
      ]) {
         expect(statementRejection(error)).toBeUndefined();
      }
   });

   it("#1405: answers a statement the rows it read refused (class 22, 21000, 54001) as a 400", () => {
      // A model casting a text column fails this way once a row arrives that
      // the cast refuses, as the dropped column above did: only the model can
      // fix it, and a 502 burned the router's server-error budget.
      for (const [code, message] of [
         ["22P02", 'invalid input syntax for type integer: "n/a"'],
         // Postgres raises the SQL-standard code too, for a cast in a few
         // types' input functions, so it is classified for both drivers.
         ["22018", "invalid character value for cast"],
         ["22012", "division by zero"],
         ["22003", "integer out of range"],
         ["22007", 'invalid input syntax for type timestamp: "soon"'],
         ["22008", 'date/time field value out of range: "2026-13-01"'],
         [
            "21000",
            "more than one row returned by a subquery used as an expression",
         ],
         ["54001", "stack depth limit exceeded"],
      ]) {
         const classified = statementRejection(
            Object.assign(new Error(message), { code, severity: "ERROR" }),
         );
         expect([code, classified]).toEqual([
            code,
            expect.any(InvalidArgumentError),
         ]);
         expect([code, isStatementDataRejection(classified)]).toEqual([
            code,
            true,
         ]);
         expect(internalErrorToHttpError(classified!)).toEqual({
            status: 400,
            json: { code: 400, message, retry: "none", scope: "all" },
         });
      }
   });

   it("#1405: leaves 0A000 and the generic class-22 code where they were", () => {
      // 0A000 is raised on the caller's statement by a server or role
      // setting (a serializable isolation level on a hot standby), not by
      // the statement; 22000 and 22023 are a bad setting's own codes.
      for (const code of ["0A000", "22000", "22023"]) {
         expect(
            statementRejection(
               Object.assign(new Error("refused"), { code, severity: "ERROR" }),
            ),
         ).toBeUndefined();
      }
   });

   it("#1405: answers Snowflake's data exceptions by their sqlState, and nothing else of Snowflake's", () => {
      // snowflake-sdk carries the SQLSTATE as `sqlState`; its `code` is its
      // own error number.
      for (const [code, sqlState, message] of [
         ["100051", "22012", "Division by zero"],
         ["100038", "22018", "Numeric value 'n/a' is not recognized"],
         ["100035", "22007", "Timestamp 'soon' is not recognized"],
         ["090150", "21000", "Single-row subquery returns more than one row."],
      ]) {
         const classified = statementRejection(
            new Error("Failed to run SQL", {
               cause: snowflakeServerError(code, sqlState, message),
            }),
         );
         expect([sqlState, classified]).toEqual([
            sqlState,
            expect.any(InvalidArgumentError),
         ]);
         expect(classified!.message).toBe(message);
      }
      // A compilation error at large, a missing object or a missing grant,
      // and a session with no current database stay the connection's.
      for (const [code, sqlState] of [
         ["002003", "42S02"],
         ["002003", "02000"],
         // Another 42000 compilation error: not one only the statement causes.
         ["002043", "42000"],
         ["003001", "42501"],
         ["090105", "22000"],
      ]) {
         expect(
            statementRejection(snowflakeServerError(code, sqlState, "refused")),
         ).toBeUndefined();
      }
      // A `sqlState` on an error that is not snowflake-sdk's is not read.
      expect(
         statementRejection(
            Object.assign(new Error("division by zero"), { sqlState: "22012" }),
         ),
      ).toBeUndefined();
   });
});

describe("statementRejection: Snowflake's 42000, by its own code (#2663)", () => {
   it("answers a syntax error (001003) and an invalid identifier (000904) as a 400 with Snowflake's message", () => {
      // Wording as Snowflake's documentation shows it, for each code.
      for (const [code, message] of [
         [
            "001003",
            "SQL compilation error:\nsyntax error line 1 at position 7 unexpected 'FORM'.",
         ],
         [
            "000904",
            "SQL compilation error: error line 1 at position 7\ninvalid identifier 'SCHEMAID'",
         ],
      ]) {
         const classified = statementRejection(
            new Error("Failed to run SQL", {
               cause: snowflakeServerError(code, "42000", message),
            }),
         );
         expect([code, classified]).toEqual([
            code,
            expect.any(InvalidArgumentError),
         ]);
         expect(isStatementDataRejection(classified)).toBe(false);
         expect(internalErrorToHttpError(classified!)).toEqual({
            status: 400,
            json: { code: 400, message, retry: "none", scope: "all" },
         });
      }
   });

   it("never answers 002003, does not exist or not authorized, as the statement's", () => {
      for (const sqlState of ["42S02", "02000", "42000"]) {
         expect(
            statementRejection(
               snowflakeServerError(
                  "002003",
                  sqlState,
                  "SQL compilation error:\nDatabase 'SALES_DB' does not exist or not authorized.",
               ),
            ),
         ).toBeUndefined();
      }
   });

   it("reads the code only with Snowflake's 42000, and only on snowflake-sdk's error", () => {
      // The same number under another SQLSTATE is not the compilation error.
      expect(
         statementRejection(snowflakeServerError("001003", "22000", "refused")),
      ).toBeUndefined();
      // A `code` of 001003 on another driver's error is not Snowflake's.
      expect(
         statementRejection(
            Object.assign(new Error("syntax error"), {
               code: "001003",
               sqlState: "42000",
            }),
         ),
      ).toBeUndefined();
   });

   it("leaves a marked session-setup failure to the 502 (#2664)", () => {
      expect(
         statementRejection(
            markSessionSetupFailure(
               snowflakeServerError("001003", "42000", "syntax error"),
            ),
         ),
      ).toBeUndefined();
   });
});

describe("snowflakeObjectMissing", () => {
   // Built by the Snowflake SDK's own constructor, from the code, sqlState and
   // wording a role without USAGE on a schema gets back from DESCRIBE TABLE.
   const missingSchema = () =>
      snowflakeServerError(
         "002003",
         "02000",
         "SQL compilation error:\nSchema 'SALES_DB.FINANCE' does not exist or not authorized.",
      );

   it("answers 404 TABLE_NOT_FOUND, naming the object but not the role", () => {
      const classified = snowflakeObjectMissing(missingSchema());
      expect(classified).toBeInstanceOf(TableNotFoundError);
      expect(internalErrorToHttpError(classified!)).toEqual({
         status: 404,
         json: {
            code: 404,
            message:
               "Schema 'SALES_DB.FINANCE' does not exist, or the connection's role is not authorized to use it.",
            reason: "TABLE_NOT_FOUND",
            retry: "none",
            scope: "all",
         },
      });
   });

   it("never passes on Snowflake's own text, which can name the role", () => {
      const error = snowflakeServerError(
         "002003",
         "02000",
         "SQL compilation error:\nSchema 'SALES_DB.FINANCE' does not exist or not authorized. Your primary role ANALYST_RO must have USAGE on it.",
      );
      const message = snowflakeObjectMissing(error)?.message;
      expect(message).toBe(
         "Schema 'SALES_DB.FINANCE' does not exist, or the connection's role is not authorized to use it.",
      );
      expect(message).not.toContain("ANALYST_RO");
   });

   it("follows the cause chain a wrapper puts it behind", () => {
      const wrapped = new Error("Failed to get tables", {
         cause: missingSchema(),
      });
      expect(snowflakeObjectMissing(wrapped)).toBeInstanceOf(
         TableNotFoundError,
      );
   });

   it("leaves the connection's own database or schema to the 5xx that pages", () => {
      const missingDatabase = snowflakeServerError(
         "002003",
         "02000",
         "SQL compilation error:\nDatabase 'SALES_DB' does not exist or not authorized.",
      );
      const bareSchema = snowflakeServerError(
         "002003",
         "02000",
         "SQL compilation error:\nSchema 'FINANCE' does not exist or not authorized.",
      );
      // Compared without case: an unquoted name in the config resolves upper.
      const home = { database: "sales_db", schema: "finance" };
      expect(snowflakeObjectMissing(missingDatabase, home)).toBeUndefined();
      expect(snowflakeObjectMissing(missingSchema(), home)).toBeUndefined();
      expect(snowflakeObjectMissing(bareSchema, home)).toBeUndefined();
   });

   it("keeps a dot inside a quoted schema name as part of the name", () => {
      const quoted = snowflakeServerError(
         "002003",
         "02000",
         "SQL compilation error:\nSchema 'SALES_DB.\"FINANCE.EU\"' does not exist or not authorized.",
      );
      expect(
         snowflakeObjectMissing(quoted, {
            database: "SALES_DB",
            schema: '"FINANCE.EU"',
         }),
      ).toBeUndefined();
      expect(
         snowflakeObjectMissing(quoted, { database: "SALES_DB", schema: "EU" }),
      ).toBeInstanceOf(TableNotFoundError);
   });

   it("still answers 404 for a schema other than the connection's own", () => {
      for (const home of [
         undefined,
         { database: "SALES_DB", schema: "MARKETING" },
         { database: "OTHER_DB", schema: "FINANCE" },
         // A connection that names no schema reads Snowflake's implicit
         // PUBLIC, which is not treated as home.
         { database: "SALES_DB" },
         { database: null, schema: null },
      ]) {
         expect(snowflakeObjectMissing(missingSchema(), home)).toBeInstanceOf(
            TableNotFoundError,
         );
      }
   });

   it("leaves Snowflake's other compilation errors alone", () => {
      // 001003 is a syntax error: the same type and family, but nothing is
      // missing.
      const syntax = snowflakeServerError(
         "001003",
         "42000",
         "SQL compilation error:\nsyntax error line 1 at position 7 unexpected 'FORM'.",
      );
      expect(snowflakeObjectMissing(syntax)).toBeUndefined();
   });
});

describe("saysLoginRefused", () => {
   it.each([
      'password authentication failed for user "reader"',
      'Error fetching schema for s.orders: password authentication failed for user "reader"',
      'Invalid SQL, Error: password authentication failed for user "reader"',
      "Login failed for user 'reader'.",
      "Error fetching schema for table dbo.orders: 18456: Login failed for user 'reader'.",
      "Access denied for user 'reader'@'10.0.0.1' (using password: YES)",
      // As this server's MySQL session guard gives it, seen on MySQL 8.
      "MySQL connection \"my\" could not open a session: Access denied for user 'root'@'172.17.0.1' (using password: ***",
      // As Postgres 16 gave it for a table.
      'Error fetching schema for public.customers: password authentication failed for user "postgres"',
      "Incorrect username or password was specified.",
      "Authentication token has expired. The user must authenticate again.",
      "The OAuth access token has expired",
      "JWT token is invalid.",
      "invalid_grant: Token has been expired or revoked.",
      "Invalid access token.",
      "All configured authentication methods failed",
      "Authentication failed",
   ])(
      "reads a rejected login off the start of the driver's message, of %p",
      (message) => {
         expect(saysLoginRefused(message)).toBe(true);
      },
   );

   it.each([
      // The model's own SQL, which the driver quotes after its message.
      'Invalid SQL, Binder Error: Referenced column "expired" not found in FROM clause!\nCandidate bindings: "token"\n\nLINE 1: SELECT token, expired FROM (SELECT 1 AS token)',
      "Invalid SQL, Catalog Error: Table with name ordres does not exist!\nDid you mean \"orders\"?\n\nLINE 1: SELECT * FROM ordres WHERE msg = 'login failed'",
      'Invalid SQL, column "invalid" does not exist\nLINE 1: SELECT token, invalid FROM t',
      "Invalid SQL, relation \"ordres\" does not exist; the statement was SELECT 'password authentication failed' FROM ordres",
      // A session that opened and whose setup failed is not a login.
      "MySQL connection \"my\" could not set up its session, so the session was closed: Access denied for user 'root'@'h' (using password: YES)",
      " password authentication failed",
      // A right on one database, not a login.
      "Access denied for user 'reader'@'10.0.0.1' to database 'sales'",
      "permission denied for table orders",
      "connect ECONNREFUSED 10.1.2.3:5432",
      "",
   ])(
      "is not a login failure where the start does not say so, of %p",
      (message) => {
         expect(saysLoginRefused(message)).toBe(false);
      },
   );
});

describe("saysLoginRefused, of a table whose path is known", () => {
   const ODD = 'public."x: login failed y"';

   it("cuts the read's prefix by the path, so a path's own words settle nothing", () => {
      // As Postgres 16 gave it for a missing table of that name.
      const missing = `Error fetching schema for ${ODD}: Unable to read schema.`;
      expect(saysLoginRefused(missing)).toBe(true);
      expect(saysLoginRefused(missing, ODD)).toBe(false);
      expect(
         saysLoginRefused(
            `Error fetching schema for ${ODD}: password authentication failed for user "u"`,
            ODD,
         ),
      ).toBe(true);
      expect(
         saysLoginRefused(
            "Error fetching schema for table dbo.orders: 18456: Login failed for user 'sa'.",
            "dbo.orders",
         ),
      ).toBe(true);
   });

   it("is not a login where the prefix names another path, and reads a message with no such prefix as it is", () => {
      expect(
         saysLoginRefused(
            "Error fetching schema for other: login failed y: Unable to read schema.",
            "s.orders",
         ),
      ).toBe(false);
      expect(
         saysLoginRefused(
            "MySQL connection \"my\" could not open a session: Access denied for user 'root'@'h' (using password: ***",
            "shop.items",
         ),
      ).toBe(true);
   });
});

describe("databaseBusyMarker", () => {
   it("names a database that had no room for a read, in each form a driver reports it", () => {
      for (const message of [
         "Connection 'pg' has no free database session: this server opens at most 10 at a time for it, and none came free within 30 s. Retry once fewer queries are running on this connection.",
         "out of shared memory",
         "canceling statement due to statement timeout",
         "sorry, too many clients already",
         "remaining connection slots are reserved for non-replication superuser connections",
         "Too many connections",
      ]) {
         expect(databaseBusyMarker(message)).toBeDefined();
      }
   });

   it("leaves a fault the package or the connection must fix to fail the load as before", () => {
      for (const message of [
         'relation "etl.persons" does not exist',
         'password authentication failed for user "reader"',
         'syntax error at or near "selec"',
         "Not found: Table proj:dataset.table was not found in location US",
         undefined,
         "",
      ]) {
         expect(databaseBusyMarker(message)).toBeUndefined();
      }
   });

   it("reads this server's session cap inside SQL Server's numbered table read, and keeps a numbered error's class", () => {
      const cap =
         "Connection 'mssql' has no free database session: this server opens at most 5 at a time for it, and none came free within 10 s.";
      expect(
         databaseBusyMarker(
            `Error fetching schema for table dbo.orders: 0: ${cap}`,
         ),
      ).toBeDefined();
      expect(
         isTransientDatabaseMessage(
            `Error fetching schema for table dbo.orders: 0: ${cap}`,
         ),
      ).toBe(true);
      expect(
         databaseBusyMarker(
            "Error fetching schema for table dbo.orders: 229: The SELECT permission was denied on the object 'orders'.",
         ),
      ).toBeUndefined();
      // A quoted path may hold a colon.
      expect(
         databaseBusyMarker(
            `Error fetching schema for table dbo."orders:archive": 0: ${cap}`,
         ),
      ).toBeDefined();
      expect(
         isTransientDatabaseMessage(
            `Error fetching schema for table dbo."orders:archive": 0: ${cap}`,
         ),
      ).toBe(true);
      expect(
         databaseBusyMarker(
            `Error fetching schema for table dbo."orders:archive": 229: The SELECT permission was denied.`,
         ),
      ).toBeUndefined();
      // And a line break, which a quoted segment keeps.
      expect(
         databaseBusyMarker(
            `Error fetching schema for table dbo."orders\narchive": 0: ${cap}`,
         ),
      ).toBeDefined();
      expect(
         isTransientDatabaseMessage(
            `Error fetching schema for table dbo."orders\narchive": 0: ${cap}`,
         ),
      ).toBe(true);
   });

   it("reads a busy database inside the wrappers a schema read puts around the driver's message", () => {
      for (const message of [
         // Postgres's table read returns its error under this prefix.
         "Error fetching schema for etl.persons: out of shared memory",
         // A .sql() source's read, as a Postgres role at its connection limit answers it.
         'Invalid SQL, too many connections for role "reader"',
         'too many connections for role "reader"',
         'too many connections for database "warehouse"',
         "the database system is starting up",
         "the database system is in recovery mode",
         "Error fetching schema for etl.persons: no more connections allowed (max_client_conn)",
         "User 'reader'@'%' already has more than 'max_user_connections' active connections",
         // Postgres's other 57P03 texts: shutting down, and a hot standby
         // that has not reached consistency yet.
         "the database system is shutting down",
         "the database system is not yet accepting connections",
         "the database system is not accepting connections",
         // MySQL 1226: a user at its max_user_connections resource limit
         // (the GRANT … WITH MAX_USER_CONNECTIONS form).
         "User 'reader' has exceeded the 'max_user_connections' resource (current value: 10)",
         // This server's session cap, built by the code the connection uses.
         `Error fetching schema for etl.persons: ${noFreeDatabaseSessionMessage({ connection: "pg", class: "query", catalogConnection: true, cap: 10, inUse: 10, waiting: 1, waitedMs: 10000, cause: "cap" })}`,
         // An error's string form, as a driver that keeps only the text gives it.
         "Error: Too many connections",
         "Error fetching schema for etl.persons: Error: out of shared memory",
      ]) {
         expect(databaseBusyMarker(message)).toBeDefined();
      }
   });

   it("does not read a busy database into a name or SQL a deterministic error quotes", () => {
      for (const message of [
         'relation "out of shared memory" does not exist',
         'column "sorry, too many clients already" does not exist',
         'syntax error at or near "Too many connections"',
         "You have an error in your SQL syntax; check the manual near 'Too many connections' at line 1",
         'Error fetching schema for "out of shared memory".t: relation does not exist',
      ]) {
         expect(databaseBusyMarker(message)).toBeUndefined();
      }
   });
});

describe("databaseRefusedRead", () => {
   it("reads again what the database refused at once, or a session it dropped", () => {
      for (const message of [
         "sorry, too many clients already",
         "remaining connection slots are reserved for non-replication superuser connections",
         "Too many connections",
         'too many connections for role "reader"',
         'too many connections for database "warehouse"',
         "the database system is starting up",
         "no more connections allowed (max_client_conn)",
         "User 'reader'@'%' already has more than 'max_user_connections' active connections",
         "(EMAXCONNSESSION) max clients reached in session mode - max clients are limited to pool_size: 15",
         "Error fetching schema for etl.persons: (EMAXCONNSESSION) max clients reached",
         "Connection terminated unexpectedly",
         "Error: sorry, too many clients already",
      ]) {
         expect(databaseRefusedRead(message)).toBe(true);
      }
   });

   it("does not read again what already waited, what would fail the same way, or what the package must fix", () => {
      for (const message of [
         noFreeDatabaseSessionMessage({
            connection: "pg",
            class: "query",
            catalogConnection: true,
            cap: 10,
            inUse: 10,
            waiting: 1,
            waitedMs: 10000,
            cause: "cap",
         }),
         "canceling statement due to statement timeout",
         "(ECHECKOUTTIMEOUT) checkout timeout",
         // The same read takes the same locks again.
         "out of shared memory",
         'relation "Too many connections" does not exist',
         'relation "etl.persons" does not exist',
         'password authentication failed for user "reader"',
         undefined,
         "",
      ]) {
         expect(databaseRefusedRead(message)).toBe(false);
      }
   });

   it("calls a pooler's refusals busy, and a dropped session not", () => {
      expect(databaseBusyMarker("(EMAXCONNSESSION) max clients")).toBe(
         "(EMAXCONNSESSION)",
      );
      expect(databaseBusyMarker("(ECHECKOUTTIMEOUT) checkout timeout")).toBe(
         "(ECHECKOUTTIMEOUT)",
      );
      expect(
         databaseBusyMarker("Connection terminated unexpectedly"),
      ).toBeUndefined();
   });
});

describe("ADMISSION_REFUSED's Retry-After", () => {
   it("is jittered from 5 to 10 seconds, so the callers one episode refused do not retry in lockstep", () => {
      const seen = new Set<string>();
      for (let i = 0; i < 400; i++) {
         const { status, json, headers } = internalErrorToHttpError(
            new AdmissionRefusedError("memory limit reached"),
         );
         expect(status).toBe(503);
         expect(json.reason).toBe("ADMISSION_REFUSED");
         const after = Number(headers?.["Retry-After"]);
         expect(Number.isInteger(after)).toBe(true);
         expect(after).toBeGreaterThanOrEqual(5);
         expect(after).toBeLessThanOrEqual(10);
         seen.add(String(after));
      }
      // Spread over the range, not one fixed value.
      expect(seen.size).toBeGreaterThan(3);
   });
});
