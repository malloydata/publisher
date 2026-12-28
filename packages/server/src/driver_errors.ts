// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Recognizers for what a database driver's error means, independent of which
 * driver threw it: an unreachable database, or rejected credentials. Matched
 * by error code and name, on the error and its `cause` chain, never by
 * Publisher's own error classes.
 */

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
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

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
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
 * a wrong host in the connection's config, which a retry will not fix. A
 * caller that waits out an outage instead of retrying one statement counts it
 * ({@link ConnectionFailureOptions.unresolvedHost}). `EAI_AGAIN` is the
 * transient DNS failure, and is in.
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

/** Node's code for a host name that does not resolve. */
const UNRESOLVED_HOST_CODE = "ENOTFOUND";

/** {@link UNRESOLVED_HOST_CODE} as a driver words it with the code dropped. */
const UNRESOLVED_HOST_MESSAGE = /^(Error: )?getaddrinfo ENOTFOUND\b/;

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
/**
 * Postgres SQLSTATEs that mean the session is gone rather than that the
 * statement was wrong: class 08 (connection exception) and the three
 * operator-intervention codes for a server shutting down.
 */
const POSTGRES_CONNECTION_SQLSTATE = /^(08[0-9A-Z]{3}|57P0[123])$/;

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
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
   // DuckDB on a DuckLake catalog whose Postgres it could not reach, as it
   // attaches the catalog or, once attached, before it reads any table. libpq
   // gives a reason for each address of the host, and the last one decides:
   // an address that refuses is often followed by one that answers. A login
   // that Postgres refused (`FATAL:`), an SSL failure and a host that does not
   // resolve are faults in the connection's config, so only the reasons of a
   // server that is away are listed.
   new RegExp(
      "^(Error: )?IO Error: (Failed to attach DuckLake MetaData |Failed to query most recent snapshot for DuckLake: |Unable to connect to Postgres at )" +
         `[\\s\\S]*(${[
            "failed: Connection refused",
            "failed: Connection timed out",
            "failed: Operation timed out",
            "failed: timeout expired",
            "failed: No route to host",
            "failed: Network is unreachable",
            "failed: Connection reset by peer",
            "server closed the connection unexpectedly",
            "FATAL: +the database system is (starting up|shutting down)",
            "FATAL: +terminating connection due to administrator command",
         ].join("|")})(?![\\s\\S]*failed: )`,
   ),
];

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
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

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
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

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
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
 *
 * The one classifier for a connection failure: the query path, a build's
 * retry answer and the store's readiness all read it, and differ only in
 * {@link ConnectionFailureOptions}.
 */
export function isConnectionFailure(
   error: unknown,
   options: ConnectionFailureOptions = {},
): boolean {
   const unresolvedHost = options.unresolvedHost ?? false;
   for (const current of causeChain(error)) {
      const { code, fatal } = current as Error & {
         code?: unknown;
         fatal?: unknown;
      };
      if (typeof code === "string") {
         if (NODE_CONNECTION_CODES.has(code)) return true;
         if (unresolvedHost && code === UNRESOLVED_HOST_CODE) return true;
         if (POSTGRES_CONNECTION_SQLSTATE.test(code)) return true;
         if (
            SQLSERVER_CONNECTION_CODES.has(code) ||
            isSqlserverConnectTimeout(current, code)
         ) {
            return !causeChainHasTlsVerificationFailure(current);
         }
      }
      if (fatal === true && !isMysqlConfigFault(code)) return true;
      // An Azure SQL database being moved, throttled or not available, as
      // the session broker's login numbers it (SQLSERVER_UNAVAILABLE_LOGIN_NUMBERS).
      const { number } = current as { number?: unknown };
      if (
         typeof number === "number" &&
         SQLSERVER_DATABASE_UNAVAILABLE_NUMBERS.has(number)
      ) {
         return true;
      }
      const message = current.message.trim();
      if (CODELESS_CONNECTION_MESSAGES.some((re) => re.test(message))) {
         return true;
      }
      if (unresolvedHost && UNRESOLVED_HOST_MESSAGE.test(message)) return true;
   }
   return false;
}

/** How {@link isConnectionFailure} reads a failure for its caller. */
interface ConnectionFailureOptions {
   /**
    * Whether a host name that does not resolve (`ENOTFOUND`) counts. False
    * (the default) on the query path and a build's retry answer, where it is
    * a wrong host a retry will not fix; true for the store's readiness, which
    * waits out any outage of its database.
    */
   unresolvedHost?: boolean;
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

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
/** Postgres SQLSTATEs for a rejected login: class 28. */
const POSTGRES_AUTH_SQLSTATE = /^28[0-9A-Z]{3}$/;

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
/** mysql2's code for a rejected user or password. */
const MYSQL_AUTH_CODES = new Set(["ER_ACCESS_DENIED_ERROR"]);

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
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

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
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
/** Azure SQL's database moved (40197), throttled (40501) or not available (40613). */
const SQLSERVER_DATABASE_UNAVAILABLE_NUMBERS = new Set([40197, 40501, 40613]);

/**
 * Azure SQL login errors that say the database is unavailable or out of
 * room, not that the credentials are wrong: tedious raises them as `ELOGIN`
 * once its own retries are spent, and the session broker's login carries the
 * number the server sent as the error's `number`
 * (`sessions/sqlserver_sessions.ts`). 40197, 40501 and 40613 are the
 * database being moved, throttled or unavailable; 10928, 10929 and 10936 its
 * resource limits.
 */
const SQLSERVER_UNAVAILABLE_LOGIN_NUMBERS = new Set([
   40197, 40501, 40613, 10928, 10929, 10936,
]);

/** Whether a SQL Server login error carries one of {@link SQLSERVER_UNAVAILABLE_LOGIN_NUMBERS}. */
function sqlserverUnavailable(error: unknown): boolean {
   for (const current of causeChain(error)) {
      const n = (current as { number?: unknown }).number;
      if (typeof n === "number" && SQLSERVER_UNAVAILABLE_LOGIN_NUMBERS.has(n)) {
         return true;
      }
   }
   return false;
}

export function isCredentialRejection(error: unknown): boolean {
   for (const current of causeChain(error)) {
      const { code } = current as Error & { code?: unknown };
      if (typeof code === "string" || typeof code === "number") {
         const value = String(code);
         if (POSTGRES_AUTH_SQLSTATE.test(value)) return true;
         if (MYSQL_AUTH_CODES.has(value)) return true;
         if (SQLSERVER_AUTH_CODES.has(value) && !sqlserverUnavailable(error)) {
            return true;
         }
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

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
/**
 * SQLSTATE classes of a statement that is wrong in itself, which fails the
 * same way on every attempt: 22, data exception (a cast of a value that does
 * not parse, a division by zero, an overflow), and 42, syntax error or access
 * rule violation. Read from Postgres's `code` and from Snowflake's `sqlState`,
 * both the standard SQLSTATE.
 */
const DETERMINISTIC_SQLSTATE = /^(22|42)[0-9A-Z]{3}$/;

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
/**
 * The SQLSTATEs in those classes not read as a statement wrong in itself: a
 * missing table or column (Postgres 42P01, 42703; Snowflake 42S02, 42S22),
 * left unclassified, since an upstream reclaimed mid-build reads the same as
 * a model defect; and a privilege the connection lacks (42501). A Postgres
 * 42501 is deterministic all the same ({@link isPostgresPrivilegeRefusal}):
 * no retry acquires the grant, and once it is granted a rebuild succeeds,
 * as a BigQuery read refused for want of a permission is settled until a
 * grant and a rebuild. A Snowflake 42501 stays unclassified.
 */
const UNCLASSIFIED_SQLSTATES: ReadonlySet<string> = new Set([
   "42P01",
   "42703",
   "42S02",
   "42S22",
   "42501",
]);

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
/**
 * BigQuery's job error reasons for a query that is wrong in itself: a
 * syntax, type or value error (`invalidQuery`), a cast or value the query
 * cannot read (`invalid`). Not `notFound` (a table, as above), and none of
 * the transient ones (`backendError`, `internalError`, `rateLimitExceeded`,
 * `quotaExceeded`, `jobBackendError`, `jobInternalError`).
 */
const BIGQUERY_DETERMINISTIC_REASONS: ReadonlySet<string> = new Set([
   "invalidQuery",
   "invalid",
]);

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
/**
 * A BigQuery message for a missing table or column, which `invalidQuery` also
 * carries: left unclassified, as a Postgres or Snowflake one is. A missing
 * dataset for the table a build writes never reaches here: the build checks
 * its container first (`ContainerNotFoundError`, deterministic).
 */
const BIGQUERY_MISSING_NAME = /unrecognized name|not found:/i;

/**
 * Whether the warehouse says the statement itself is wrong: a Postgres or
 * Snowflake SQLSTATE in class 22 or 42 (less the missing-object and privilege
 * codes), or a BigQuery `invalidQuery` / `invalid` job error that names no
 * missing table or column. Read off the driver's fields on the error and its
 * cause chain; a transient error (40001, 40P01, class 08, 53, 57, a BigQuery
 * backend or quota reason) never matches.
 */
export function isDeterministicWarehouseError(err: unknown): boolean {
   for (const e of causeChain(err)) {
      const fields = e as Error & {
         code?: unknown;
         sqlState?: unknown;
         reason?: unknown;
         errors?: unknown;
      };
      for (const value of [
         fields.code,
         fields.sqlState,
         snowflakeStateInMessage(e.message),
      ]) {
         if (typeof value !== "string") continue;
         if (
            DETERMINISTIC_SQLSTATE.test(value) &&
            !UNCLASSIFIED_SQLSTATES.has(value)
         ) {
            return true;
         }
      }
      const reasons = [
         fields.reason,
         ...(Array.isArray(fields.errors)
            ? fields.errors.map((x) => (x as { reason?: unknown })?.reason)
            : []),
      ];
      if (
         reasons.some(
            (r) =>
               typeof r === "string" && BIGQUERY_DETERMINISTIC_REASONS.has(r),
         ) &&
         !BIGQUERY_MISSING_NAME.test(e.message)
      ) {
         return true;
      }
   }
   return false;
}

/**
 * The SQLSTATE of a Snowflake error as its text carries it when it arrives
 * through DuckDB's `snowflake` passthrough, which keeps only the message:
 * `100038 (22018): Numeric value 'TZM' is not recognized`, its six-digit
 * error code and its SQLSTATE in parentheses, at the start of a line.
 */
export function snowflakeStateInMessage(
   message: string | undefined,
): string | undefined {
   return /(?:^|\n|: )\d{6} \(([0-9A-Z]{5})\):/.exec(message ?? "")?.[1];
}

/** Whether `err` is Postgres refusing a privilege (SQLSTATE 42501 in `code`). */
export function isPostgresPrivilegeRefusal(err: unknown): boolean {
   for (const e of causeChain(err)) {
      if ((e as Error & { code?: unknown }).code === "42501") return true;
   }
   return false;
}

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
/**
 * Postgres SQLSTATEs and driver codes that decide the class whatever the
 * message says. Never transient:
 * - class 28, a refused login: the credentials are wrong;
 * - 3D000, the database does not exist;
 * - 53100, disk full: it does not clear by itself in a retry's time;
 * - 57014, the statement was canceled by its timeout: it already waited, and
 *   would only wait again.
 */
const PERMANENT_CODES = new Set(["3D000", "53100", "57014"]);
const PERMANENT_CODE = /^28[0-9A-Z]{3}$/;

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
/**
 * Transient: a database at its connection limit (53300), shutting down,
 * crashed or not yet accepting sessions (57P01, 57P02, 57P03), a session lost
 * (08006, 08003) or never established (08001), and Node's socket failures
 * for the same: a reset, a refused connect, a timed-out connect or a pipe
 * that broke, and a DNS lookup that could not answer now (`EAI_AGAIN`; a name
 * that does not resolve, `ENOTFOUND`, is a wrong host and is permanent).
 * MySQL's too many connections (1040) and Azure SQL's request and session
 * limits (10928, 10929, and an elastic pool's 10936) are the same condition
 * on those databases, and so is an Azure SQL database being moved, throttled
 * or not yet available (40197, 40501, 40613).
 */
const TRANSIENT_CODES = new Set([
   "53300",
   "57P01",
   "57P02",
   "57P03",
   "08006",
   "08003",
   "08001",
   "ECONNRESET",
   "ECONNREFUSED",
   "ETIMEDOUT",
   "EPIPE",
   "EAI_AGAIN",
   "ER_CON_COUNT_ERROR",
]);

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
/** mysql2's `errno` and tedious's `number` for the codes above. */
const TRANSIENT_ERROR_NUMBERS = new Set([
   1040, 10928, 10929, 10936, 40197, 40501, 40613,
]);

/**
 * What a driver's error says about the database, in the shape a driver could
 * tag its own errors with:
 * - `auth`: the connection's credentials were rejected
 *   ({@link isCredentialRejection});
 * - `unreachable`: the database could not be reached or the session was lost
 *   ({@link isConnectionFailure});
 * - `deterministic`: the statement is wrong in itself, or the connection lacks
 *   a grant ({@link isDeterministicWarehouseError},
 *   {@link isPostgresPrivilegeRefusal});
 * - `timeout`: the statement was canceled by its timeout (57014);
 * - `busy`: the database had no room for the session now (a code in
 *   {@link TRANSIENT_CODES} or {@link TRANSIENT_ERROR_NUMBERS} that is not
 *   already unreachable: 53300, `ER_CON_COUNT_ERROR`, 1040, and Azure SQL's
 *   10928, 10929, 10936, 40197, 40501 and 40613);
 * - `unknown`: none of these.
 *
 * The first that applies wins, in that order. It reads codes only (and the
 * codeless messages {@link isConnectionFailure} reads); what a caller does
 * with a kind (retry, answer 502, keep serving) is the caller's policy.
 */
type ConnectionErrorKind =
   | "unreachable"
   | "auth"
   | "busy"
   | "timeout"
   | "deterministic"
   | "unknown";

/**
 * The {@link ConnectionErrorKind} of `error`. The query path (`errors.ts`
 * `databaseAccessFailure`) and a build's retry answer (`classifyBuildError`) read
 * it. A package load reads the same codes through its own transient policy
 * (`transient_database_errors.ts`), which differs on purpose for now:
 * EHOSTUNREACH and ENETUNREACH are `unreachable` here, so a query or a build
 * answers them as retryable, but a load does not retry them.
 */
// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
export function classifyDriverError(error: unknown): ConnectionErrorKind {
   if (isCredentialRejection(error)) return "auth";
   if (isConnectionFailure(error)) return "unreachable";
   if (
      isDeterministicWarehouseError(error) ||
      isPostgresPrivilegeRefusal(error)
   ) {
      return "deterministic";
   }
   const chain = [...causeChain(error)];
   // Timeout before busy across the whole chain, whichever wraps which.
   if (
      chain.some((current) => (current as { code?: unknown }).code === "57014")
   ) {
      return "timeout";
   }
   for (const current of chain) {
      const { code, errno, number } = current as Error & {
         code?: unknown;
         errno?: unknown;
         number?: unknown;
      };
      if (typeof code === "string" && TRANSIENT_CODES.has(code)) return "busy";
      for (const n of [errno, number]) {
         if (typeof n === "number" && TRANSIENT_ERROR_NUMBERS.has(n)) {
            return "busy";
         }
      }
   }
   return "unknown";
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

/**
 * SQL Server's table read (`Error fetching schema for table <path>: 0: `)
 * in front of this server's own session-cap refusal, which carries no SQL
 * Server error number. Only that refusal: a numbered server error keeps its
 * number. The path may hold a colon (`dbo."orders:archive"`), so it is read
 * up to the first `: 0: Connection '`, not the first colon, and across a line
 * break a quoted segment keeps.
 */
export const SQLSERVER_UNNUMBERED_SCHEMA_READ =
   /^Error fetching schema for table [\s\S]+?: 0: (?=Connection ')/;

/** The error and every error it wraps, a multi-address connect's members included. */
export function driverFailureChain(failure: unknown): Error[] {
   // A host name with several addresses (`localhost`) fails as an
   // AggregateError with an empty message: its members say why.
   return [...causeChain(failure)].flatMap((e) =>
      e instanceof AggregateError
         ? [e, ...e.errors.flatMap((member) => [...causeChain(member)])]
         : [e],
   );
}

/**
 * Whether a driver's message, with a schema read's prefix stripped, says the
 * failure is transient: {@link TRANSIENT_MESSAGES}, unless a deterministic
 * marker or {@link PERMANENT_MESSAGES} says otherwise.
 */
export function transientDriverMessage(message: string | undefined): boolean {
   if (!message || hasDeterministicMarker(message)) return false;
   const driverMessage = message
      .replace(SQLSERVER_UNNUMBERED_SCHEMA_READ, "")
      .replace(/^Error fetching schema for [^:]*: /, "")
      .replace(/^Invalid SQL, /, "")
      .replace(/^Error: /, "")
      .trim();
   if (PERMANENT_MESSAGES.some((re) => re.test(driverMessage))) return false;
   return TRANSIENT_MESSAGES.some((re) => re.test(driverMessage));
}

// The code tables (PERMANENT_CODES, PERMANENT_CODE, TRANSIENT_CODES,
// TRANSIENT_ERROR_NUMBERS) live in driver_errors.ts beside the other driver
// codes. The load policy (transient_database_errors.ts) reads them its own way: EHOSTUNREACH and
// ENETUNREACH are unreachable to classifyDriverError (a query answers them
// as retryable) but are not in TRANSIENT_CODES, so a load does not retry
// them. Kept as it is here; aligning the two is a behaviour change.

/** What an error's own driver code says: transient, permanent, or nothing. */
export function driverCodeVerdict(error: Error): boolean | undefined {
   const { code, errno, number } = error as Error & {
      code?: unknown;
      errno?: unknown;
      number?: unknown;
   };
   if (typeof code === "string") {
      if (PERMANENT_CODES.has(code) || PERMANENT_CODE.test(code)) return false;
      if (TRANSIENT_CODES.has(code)) return true;
   }
   for (const n of [errno, number]) {
      if (typeof n === "number" && TRANSIENT_ERROR_NUMBERS.has(n)) return true;
   }
   return undefined;
}

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
/**
 * The wordings of {@link PERMANENT_CODES}, for an error whose code was
 * dropped. Read before the transient ones.
 */
const PERMANENT_MESSAGES = [
   /^password authentication failed for user /,
   /^no pg_hba\.conf entry for /,
   /^database "[^"]*" does not exist$/,
   /^canceling statement due to statement timeout$/,
   /^could not (extend|write to) file /,
];

// MALLOY-GAP(unfiled): ConnectionErrorKind from each db-* driver
/**
 * The wordings of {@link TRANSIENT_CODES}, and of the drivers and poolers
 * that raise the same conditions with no code.
 */
const TRANSIENT_MESSAGES = [
   // Postgres 53300: max_connections reached, or a role's or database's own
   // limit.
   /^sorry, too many clients already/,
   /^remaining connection slots are reserved/,
   /^too many connections for (role|database) /,
   // Postgres 57P01, 57P02, 57P03.
   /^terminating connection due to administrator command/,
   /^terminating connection due to unexpected postmaster exit/,
   /^terminating connection because of crash of another server process/,
   /^the database system is (starting up|shutting down|in recovery mode|not yet accepting connections|not accepting connections)/,
   // node-pg: a session lost, or a connect that timed out.
   /^Connection terminated unexpectedly$/,
   /^Connection terminated due to connection timeout$/,
   /^Client has encountered a connection error and is not queryable$/,
   // pg-pool: no session came free (or none could be opened) in time.
   /^timeout exceeded when trying to connect$/,
   // This server's own per-connection session cap (noFreeDatabaseSessionMessage).
   /^Connection '[^']*' has no free database session/,
   // A login of this server's that did not finish in its caller's wait
   // (SessionLoginTimeoutError).
   /^Connection '.*' did not finish logging in to its database/,
   // A Node socket error as a driver words it with the code dropped.
   /^(connect|read|write|getaddrinfo) (ECONNRESET|ECONNREFUSED|ETIMEDOUT|EPIPE|EAI_AGAIN)\b/,
   // PgBouncer's max_client_conn; Supavisor's session limit and checkout
   // wait; MySQL's max_connections.
   /^no more connections allowed/,
   /\(EMAXCONNSESSION\)/,
   /\(ECHECKOUTTIMEOUT\)/,
   /^Too many connections$/,
];

/**
 * Whether a driver failure is transient by its codes and messages alone: the
 * driver's code, on the error or any error it wraps, wins (a permanent code
 * over anything its message says); only with no telling code is it read by
 * its message. The DuckDB refusals, fatal errors and this server's own
 * error classes are read by their callers (`databaseFailureClass`).
 */
export function isTransientDriverFailure(error: unknown): boolean {
   if (typeof error === "string") return transientDriverMessage(error);
   const chain = driverFailureChain(error);
   for (const current of chain) {
      const verdict = driverCodeVerdict(current);
      if (verdict !== undefined) return verdict;
   }
   return chain.some((current) => transientDriverMessage(current.message));
}
