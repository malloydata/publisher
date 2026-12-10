// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Recognizers for what a database driver's error means, independent of which
 * driver threw it: an unreachable database, or rejected credentials. Matched
 * by error code and name, on the error and its `cause` chain, never by
 * Publisher's own error classes.
 */

/**
 * Lower-cased substrings of a message that mark a failure as deterministic: a
 * defect in the statement or the model, or a grant the connection lacks. Read
 * before any transient or busy marker, so a defect whose message quotes a name
 * or echoes SQL containing one (a `timeout` column, a relation named after an
 * error) is still read as the defect it is.
 */
const DETERMINISTIC_MARKERS: readonly string[] = [
   // Malloy and SQL compile defects.
   "failed to compile",
   "compilation error",
   "syntax error",
   "parser error",
   // Postgres data exceptions (SQLSTATE class 22) by their own wording, for
   // a build that carries the message without the code (a DuckDB passthrough
   // of a Postgres query).
   "invalid input syntax for type",
   "division by zero",
   "numeric field overflow",
   "value too long for type",
   // A grant the connection lacks; no retry acquires it.
   "permission denied",
   "access denied",
];

/** Whether `message` says the failure is deterministic ({@link DETERMINISTIC_MARKERS}). */
export function hasDeterministicMarker(message: string): boolean {
   const lower = message.toLowerCase();
   return DETERMINISTIC_MARKERS.some((m) => lower.includes(m));
}

/**
 * Whether `message` is DuckDB's out-of-memory error: a block it could not
 * allocate, pin or offload, or the `max_temp_directory_size` cap. DuckDB opens
 * every one with its error type, so the type is matched at the start of the
 * message. Matched anywhere, the words would also match a conversion error
 * quoting a value that says "Out of Memory Error", or a binder error naming a
 * `max_temp_directory_size` column.
 */
export function isDuckDBOutOfMemory(message: string): boolean {
   return message.startsWith("Out of Memory Error: ");
}

/**
 * Whether `message` is DuckDB's refusal to write an encrypted file because its
 * crypto module is read-only (httpfs is not loaded). The words are the same
 * for every encrypted write: a spill to an encrypted temp file, an encrypted
 * database attached, an encrypted parquet file written. So the text alone
 * never says which; duckdb_spill.ts marks a spill where the connection knows
 * it is one.
 */
export function isDuckDBReadOnlyCryptoRefusal(message: string): boolean {
   // DuckDB puts two spaces after the colon.
   return /^Invalid Configuration Error:\s+DuckDB currently has a read-only crypto module loaded\./.test(
      message,
   );
}

/**
 * Node's codes for a socket that could not connect or was cut. Postgres,
 * MySQL and Snowflake all surface these, on the error itself or on its `cause`.
 *
 * `ENOTFOUND` is left out: a host name that does not resolve is almost always
 * a wrong host in the connection's config, which a retry will not fix.
 * `EAI_AGAIN` is the transient DNS failure, and is in.
 */
const NODE_CONNECTION_CODES = new Set([
   "ECONNREFUSED",
   "ECONNRESET",
   "ECONNABORTED",
   "EPIPE",
   "ETIMEDOUT",
   "EAI_AGAIN",
   "EHOSTUNREACH",
   "ENETUNREACH",
]);

/**
 * Postgres SQLSTATEs that mean the session is gone rather than that the
 * statement was wrong: class 08 (connection exception) and the three
 * operator-intervention codes for a server shutting down.
 */
const POSTGRES_CONNECTION_SQLSTATE = /^(08[0-9A-Z]{3}|57P0[123])$/;

/**
 * Messages that arrive with no code, matched from the start of the message so
 * a value quoted later in it cannot match.
 *
 * node-pg raises "Connection terminated unexpectedly" with no code.
 *
 * `@malloydata/db-mysql` wraps every query error in `new Error(e)`, which keeps
 * only the text, prefixed "Error: ", and drops mysql2's `code` and `fatal`. So
 * a MySQL connection lost during or between queries is recognized by mysql2's
 * own wording: a closed connection reused, a connection the server closed, or
 * a Node socket error, which Node words as `<syscall> <CODE>`. A connection
 * refused at connect time keeps its code: the driver connects outside that
 * wrapper.
 */
const CODELESS_CONNECTION_MESSAGES = [
   /^Connection terminated unexpectedly$/,
   /^(Error: )?Can't add new command when connection is in closed state$/,
   /^(Error: )?Connection lost: The server closed the connection\.$/,
   new RegExp(
      `^(Error: )?(connect|read|write|getaddrinfo) (${[
         ...NODE_CONNECTION_CODES,
      ].join("|")})\\b`,
   ),
   // tedious's wording for a SQL Server it could not reach, kept by the
   // SQL Server connector's table lookup, which returns a failure as text with
   // the code dropped: a connect that timed out (`… in 15000ms`) or failed
   // (`… - <reason>`), optionally after an Azure redirect. A reason naming a
   // certificate is excluded: that is a TLS verification failure, a fault in
   // the connection's config rather than a server that is down.
   /^Failed to connect to \S+( \(redirected from \S+\))?( in \d+ms| - (?!.*certificate).+)$/i,
];

/**
 * mysql2 codes that come with `fatal` for a fault in the connection's config,
 * which a retry will not fix. mysql2 marks every handshake and auth-switch
 * error fatal, so `fatal` alone cannot tell these from a server that is down.
 * An explicit list rather than an `ER_` prefix, because some fatal `ER_` codes
 * are transient (`ER_CON_COUNT_ERROR`, too many connections, and
 * `ER_SERVER_SHUTDOWN`) and some config faults have no `ER_` prefix.
 * `ER_ACCESS_DENIED_ERROR` is here so it is never read as unreachable; it
 * answers as rejected credentials.
 */
const MYSQL_CONFIG_CODES = new Set([
   "ER_ACCESS_DENIED_ERROR",
   "ER_BAD_DB_ERROR",
   "ER_NOT_SUPPORTED_AUTH_MODE",
   "AUTH_SWITCH_PLUGIN_ERROR",
   "MYSQL_CLEAR_PASSWORD_NOT_ENABLED",
]);

function isMysqlConfigFault(code: unknown): boolean {
   return (
      typeof code === "string" &&
      (MYSQL_CONFIG_CODES.has(code) || code.startsWith("HANDSHAKE_"))
   );
}

/**
 * tedious's codes for a SQL Server it could not reach: the TCP connect failed
 * or was cut (`ESOCKET`), or the SQL Browser lookup for a named instance
 * failed (`EINSTLOOKUP`). The `mssql` wrapper keeps the code when it rewraps,
 * and a connection cut mid-query reaches the caller as its `RequestError`
 * carrying `ESOCKET`, so these are read off the code alone. `ELOGIN` is
 * deliberately absent: it carries every server-side login refusal, which is a
 * config fault (see {@link isCredentialRejection}).
 */
const SQLSERVER_CONNECTION_CODES = new Set(["ESOCKET", "EINSTLOOKUP"]);

/**
 * tedious's `ETIMEOUT` names two different timeouts: the connect timeout, on
 * its `ConnectionError`, and the request timeout, on its `RequestError`, which
 * is a query that ran longer than `requestTimeoutMs`. Only the first is a
 * server that could not be reached; the second answered as unreachable would
 * tell a caller to retry the slow query. `mssql` rewraps both and names its
 * own classes, so the class name tells them apart. The name is mssql's, not
 * tedious's, so this depends on the connector reaching tedious through mssql.
 */
function isSqlserverConnectTimeout(error: Error, code: string): boolean {
   return code === "ETIMEOUT" && error.name === "ConnectionError";
}

/**
 * Node's TLS verification codes. tedious raises a certificate the client
 * cannot verify as an `ESOCKET` whose `cause` is the TLS error, so without
 * this a self-signed certificate on a server with `encrypt` on would read as
 * a server that is down and answer as retryable. It is a fault in the
 * connection's config (`trustServerCertificate`, `hostNameInCertificate`, or
 * the CA bundle), which a retry will not fix.
 */
const TLS_VERIFICATION_CODES = new Set([
   "CERT_HAS_EXPIRED",
   "DEPTH_ZERO_SELF_SIGNED_CERT",
   "ERR_TLS_CERT_ALTNAME_INVALID",
   "SELF_SIGNED_CERT_IN_CHAIN",
   "UNABLE_TO_GET_ISSUER_CERT",
   "UNABLE_TO_GET_ISSUER_CERT_LOCALLY",
   "UNABLE_TO_VERIFY_LEAF_SIGNATURE",
]);

/**
 * The error `error` wraps: its `cause`, or, for the `mssql` driver, its
 * `originalError`. mssql rewraps tedious's error in its own class and keeps
 * the original there rather than on `cause`, so a walk that read only `cause`
 * would stop at mssql's error and never see what tedious attached beneath it
 * (the TLS failure under an `ESOCKET`, for one).
 */
function wrappedError(error: Error): unknown {
   if (error.cause instanceof Error) return error.cause;
   return (error as Error & { originalError?: unknown }).originalError;
}

function causeChainHasTlsVerificationFailure(error: Error): boolean {
   let current: unknown = wrappedError(error);
   for (let depth = 0; depth < 8 && current instanceof Error; depth++) {
      const { code } = current as Error & { code?: unknown };
      if (typeof code === "string" && TLS_VERIFICATION_CODES.has(code)) {
         return true;
      }
      current = wrappedError(current);
   }
   return false;
}

/**
 * Whether `error` means the database could not be reached, as opposed to the
 * database running the statement and rejecting it.
 *
 * Read from the driver's structured fields on the error and its `cause` chain:
 * a Node socket code, a Postgres connection SQLSTATE, a tedious socket or
 * connect-timeout code (unless it wraps a TLS verification failure, which is
 * config), or mysql2's `fatal` flag unless the same error carries a config-fault
 * code ({@link MYSQL_CONFIG_CODES}). Message text is the last resort, for
 * drivers that raise one with no code, and is matched whole so a value quoted
 * inside a longer message cannot match.
 */
export function isConnectionFailure(error: unknown): boolean {
   for (const current of causeChain(error)) {
      const { code, fatal } = current as Error & {
         code?: unknown;
         fatal?: unknown;
      };
      if (typeof code === "string") {
         if (NODE_CONNECTION_CODES.has(code)) return true;
         if (POSTGRES_CONNECTION_SQLSTATE.test(code)) return true;
         if (
            SQLSERVER_CONNECTION_CODES.has(code) ||
            isSqlserverConnectTimeout(current, code)
         ) {
            return !causeChainHasTlsVerificationFailure(current);
         }
      }
      if (fatal === true && !isMysqlConfigFault(code)) return true;
      const message = current.message.trim();
      if (CODELESS_CONNECTION_MESSAGES.some((re) => re.test(message))) {
         return true;
      }
   }
   return false;
}

/**
 * `error` and the Errors it wraps (see {@link wrappedError}: `cause`, or
 * mssql's `originalError`), outermost first, at most eight deep. The one walk
 * the driver-error recognizers share: a driver's structured fields (`code`,
 * `fatal`, `severity`) sit on whichever error in the chain the driver raised,
 * and a wrapper such as db_utils's "Failed to get schemas ..." puts that one
 * behind a `cause`.
 */
export function* causeChain(error: unknown): Iterable<Error> {
   let current: unknown = error;
   for (let depth = 0; depth < 8 && current instanceof Error; depth++) {
      yield current;
      current = wrappedError(current);
   }
}

/** Postgres SQLSTATEs for a rejected login: class 28. */
const POSTGRES_AUTH_SQLSTATE = /^28[0-9A-Z]{3}$/;

/** mysql2's code for a rejected user or password. */
const MYSQL_AUTH_CODES = new Set(["ER_ACCESS_DENIED_ERROR"]);

/**
 * tedious's code for every login the server refused: a wrong user or password
 * (its 18456), a database the login cannot open (4060), a login not permitted
 * for this kind of connection (18452). The server's own message rides along,
 * so the response says which. It is also what tedious raises when the login
 * exchange ends without an acknowledgement, which is still not a server that
 * is down. EFEDAUTH is a Microsoft Entra sign-in the identity platform
 * refused, such as a wrong client secret.
 */
const SQLSERVER_AUTH_CODES = new Set(["ELOGIN", "EFEDAUTH"]);

/**
 * Snowflake's login failures, as its server reports them in `code`: a wrong
 * user or password (390100), an invalid key-pair JWT (390144), an invalid ID
 * token (390195), an expired OAuth token (390318). Session-token codes are
 * left out, because the SDK renews those itself.
 */
const SNOWFLAKE_AUTH_CODES = new Set(["390100", "390144", "390195", "390318"]);

/**
 * Whether `error` means the database rejected the connection's credentials.
 *
 * Read from the driver's fields on the error and its `cause` chain: a Postgres
 * SQLSTATE in class 28, mysql2's `ER_ACCESS_DENIED_ERROR`, tedious's `ELOGIN` or
 * `EFEDAUTH`, a Snowflake login code, or the `BigQueryAuthenticationError`
 * Malloy's BigQuery driver raises for a rejected key or token.
 */
export function isCredentialRejection(error: unknown): boolean {
   for (const current of causeChain(error)) {
      const { code } = current as Error & { code?: unknown };
      if (typeof code === "string" || typeof code === "number") {
         const value = String(code);
         if (POSTGRES_AUTH_SQLSTATE.test(value)) return true;
         if (MYSQL_AUTH_CODES.has(value)) return true;
         if (SQLSERVER_AUTH_CODES.has(value)) return true;
         if (SNOWFLAKE_AUTH_CODES.has(value)) return true;
      }
      if (current.name === "BigQueryAuthenticationError") return true;
      // tedious raises a refused Entra sign-in as an AggregateError holding
      // the EFEDAUTH error and the identity platform's, which mssql keeps on
      // originalError; the code is on a member, not on the chain.
      if (current instanceof AggregateError) {
         for (const member of current.errors) {
            const memberCode = (member as { code?: unknown } | null)?.code;
            if (
               typeof memberCode === "string" &&
               SQLSERVER_AUTH_CODES.has(memberCode)
            ) {
               return true;
            }
         }
      }
   }
   return false;
}

/**
 * A file DuckDB could not open because it is not there, as a table whose
 * data file was deleted under it raises: a local file (`IO Error: Cannot
 * open file "<path>": No such file or directory`), or an object-store or
 * HTTP object that answered 404, in the forms httpfs and the Azure
 * extension report it (`HTTP GET error on '<url>' (HTTP 404 …)`, `Unable to
 * connect to URL "<url>": 404 (Not Found)`, `BlobNotFound`).
 */
const MISSING_FILE = [
   /IO Error: Cannot open file "[^"]*": No such file or directory/,
   /HTTP (?:[A-Z]+ )?error (?:on|reading) '(?:gs|gcs|s3|s3a|s3n|r2|az|azure|abfss|https?):\/\/[^']*'[^\n(]*\(HTTP 404\b/i,
   /Unable to connect to URL "(?:gs|gcs|s3|s3a|s3n|r2|az|azure|abfss|https?):\/\/[^"]*":\s*404\b/i,
   /'(?:az|azure|abfss):\/\/[^']*'[^\n]*?\b(?:404\b|BlobNotFound|PathNotFound)/i,
];

/** Whether `error` is DuckDB failing to open a file or object that is not there. */
export function isMissingFile(error: unknown): boolean {
   return [...causeChain(error)].some((e) =>
      MISSING_FILE.some((pattern) => pattern.test(e.message)),
   );
}

/**
 * An object store refusing a read, as DuckDB's httpfs reports it: `HTTP GET
 * error on '<url>' (HTTP 403 Forbidden)`, `HTTP GET error reading '<url>' in
 * region '' (HTTP 403 …)` (S3), `HTTP error on '<url>' (HTTP 401 …)` (GCS).
 * Only 401 and 403 on an object-store or HTTP URL: anything else (a 404, a
 * 500, a refused socket) is not a refusal of access.
 */
const OBJECT_STORE_REFUSAL =
   /HTTP (?:[A-Z]+ )?error (?:on|reading) '((?:gs|gcs|s3|s3a|s3n|r2|az|azure|abfss|https?):\/\/[^']*)'[^\n(]*\(HTTP (?:401|403)\b/i;

/**
 * The same refusal in the forms other DuckDB extensions raise it: the Azure
 * extension's (`… 'az://…' … 403 …`, `AuthorizationFailure`,
 * `AuthorizationPermissionMismatch`) and the double-quoted `Unable to
 * connect to URL "<url>": 403 (Forbidden)`.
 */
const OTHER_OBJECT_STORE_REFUSALS = [
   /Unable to connect to URL "((?:gs|gcs|s3|s3a|s3n|r2|az|azure|abfss|https?):\/\/[^"]*)":\s*40[13]\b/i,
   /'((?:az|azure|abfss):\/\/[^']*)'[^\n]*?\b(?:40[13]\b|AuthorizationFailure|AuthorizationPermissionMismatch|AuthenticationFailed)/i,
   /((?:https?):\/\/[a-z0-9-]+\.(?:blob|dfs)\.core\.windows\.net\/[^\s'"]*)[^\n]*?\b(?:40[13]\b|AuthorizationFailure|AuthorizationPermissionMismatch|AuthenticationFailed)/i,
];

/**
 * Whether `error` is an object store refusing to let the database read the
 * files behind a table (a DuckLake data path, a Parquet or CSV file it
 * reads): the database ran, and its storage credentials were refused.
 * Matched on the message, on the error and its `cause` chain, since httpfs
 * raises it with no code.
 */
export function isObjectStoreRefusal(error: unknown): boolean {
   return objectStoreRefusalUrl(error) !== undefined;
}

/** The URL an object store refused ({@link isObjectStoreRefusal}), or undefined. */
export function objectStoreRefusalUrl(error: unknown): string | undefined {
   for (const current of causeChain(error)) {
      for (const pattern of [
         OBJECT_STORE_REFUSAL,
         ...OTHER_OBJECT_STORE_REFUSALS,
      ]) {
         const match = pattern.exec(current.message);
         if (match) return match[1];
      }
   }
   return undefined;
}

/** A storage URL as its bucket (or account and container) and object path. */
function storageLocationOf(
   url: string,
): { bucket: string; path: string } | undefined {
   let u: URL;
   try {
      u = new URL(url);
   } catch {
      return undefined;
   }
   const segments = u.pathname.split("/").filter(Boolean);
   const scheme = u.protocol.replace(/:$/, "").toLowerCase();
   const host = u.hostname.toLowerCase();
   if (["gs", "gcs", "s3", "s3a", "s3n", "r2"].includes(scheme)) {
      return { bucket: host, path: segments.join("/") };
   }
   if (["az", "azure", "abfss"].includes(scheme)) {
      // abfss://container@account.dfs.core.windows.net/path
      const container = u.username || segments.shift() || "";
      return { bucket: container, path: segments.join("/") };
   }
   if (host === "storage.googleapis.com" || /^s3[.-]/.test(host)) {
      const bucket = segments.shift() ?? "";
      return { bucket, path: segments.join("/") };
   }
   const s3 =
      /^(.+)\.s3[.-][a-z0-9.-]*amazonaws\.com$/.exec(host) ??
      /^(.+)\.s3\.amazonaws\.com$/.exec(host);
   if (s3) return { bucket: s3[1], path: segments.join("/") };
   if (/\.(blob|dfs)\.core\.windows\.net$/.test(host)) {
      const bucket = segments.shift() ?? "";
      return { bucket, path: segments.join("/") };
   }
   return { bucket: host, path: segments.join("/") };
}

/**
 * Whether `url` lies under one of `locations` (a storage destination's or a
 * DuckLake catalog's data path), across the spellings one location has
 * (`gs://b/p` and `https://storage.googleapis.com/b/p`, `s3://b/p` and
 * `https://b.s3.amazonaws.com/p`).
 */
export function isUnderStorageLocation(
   url: string,
   locations: readonly string[],
): boolean {
   const at = storageLocationOf(url);
   if (!at) return false;
   return locations.some((location) => {
      const root = storageLocationOf(location);
      if (!root || root.bucket !== at.bucket) return false;
      const prefix = root.path.replace(/\/+$/, "");
      return (
         prefix === "" || at.path === prefix || at.path.startsWith(`${prefix}/`)
      );
   });
}
