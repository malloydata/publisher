// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { components } from "./api";
import { refusalClause } from "./finding_wording";
import { MalloyError, type LogMessage } from "@malloydata/malloy";
import { PUBLISHER_CONFIG_NAME } from "./constants";
import { recordDuckDBRefusal } from "./duckdb_instance_metrics";
import { logger } from "./logger";
import type { EligibilityRefusalReason } from "./materialization_metrics";
import type { InheritedFilterReason } from "./inherited_filter_reasons";
import {
   causeChain,
   classifyDriverError,
   hasDeterministicMarker,
   isConnectionFailure,
   isCredentialRejection,
   isTransientDriverFailure,
   objectStoreRefusalUrl,
   SQLSERVER_UNNUMBERED_SCHEMA_READ,
} from "./driver_errors";
import { redactLocation, redactSecrets, redactSecretsDeep } from "./redaction";
import { RetrievalSettingsError } from "./settings/errors";

/** A load finding as the API carries it (service/inputs/binding_check.ts). */
type LoadFinding = components["schemas"]["LoadFinding"];

export {
   isConnectionFailure,
   isCredentialRejection,
   SQLSERVER_UNNUMBERED_SCHEMA_READ,
};

// Client-facing bodies for internal failures. The specific message can carry a
// filesystem path, an SQL fragment or an upstream host, so it is logged
// server-side and NOT returned.
//
// Generalizing is decided per branch, not by status class: every 4xx returns
// its message (it names what the caller must change) except the 424 for
// rejected credentials, whose driver text can name a user or account; 503 and
// 504 return server-composed messages, though the worker-pool 503s
// interpolate the underlying failure. A NEW 5xx branch must generalize if its
// message comes from a driver, a worker, or the filesystem.
//
// A refused filesystem access (EACCES, EPERM, EROFS) is the exception: only
// the operator can fix it, so its body names the path, composed from the
// errno's fields and never copied from the message.
//
// No error body carries a correlation id yet; adding one belongs server-wide,
// not to this branch alone.
const GENERIC_INTERNAL_MESSAGE = "Internal server error.";
const GENERIC_UPSTREAM_MESSAGE = "Upstream connection error.";
const GENERIC_UNREACHABLE_MESSAGE =
   "The database connection is down: the database could not be reached, so the query did not run.";
const GENERIC_AUTH_MESSAGE =
   "The database rejected the connection's credentials. Check the connection's user, password, key or token.";

/**
 * Cap on the logged detail. The message is unbounded and caller-influenced (a
 * driver error can echo the caller's whole SQL), and a log sink with a max line
 * size drops the largest lines first -- the ones worth keeping.
 */
const MAX_LOGGED_DETAIL_CHARS = 2000;

/**
 * Log an internal failure's detail server-side, where the response stops
 * carrying it.
 *
 * - Fields are copied out because `message`/`stack` are non-enumerable, so
 *   logging the Error itself serializes to `{"error":{}}`.
 * - They are nested under `error` because a top-level `message` is winston's
 *   reserved key and would be fused into the summary, making it unique per
 *   failure and useless for grouping or alerting.
 * - Control characters, NEL and U+2028/U+2029 are stripped so caller text
 *   cannot forge log lines; `format.json()` does not escape the latter three.
 * - Every credential is redacted (`redactSecrets` for the operator): a failed
 *   DuckLake attach echoes the metadata connection string, password included,
 *   and an object store's refusal quotes the signed URL it read.
 * - `level` is `warn` for upstream failures, which a caller can drive in a loop,
 *   so they do not flood the error log meant for our own bugs.
 */
export function logInternalFailure(
   summary: string,
   error: Error,
   level: "error" | "warn" = "error",
): void {
   // Strip first, cap second: the caller decides how much of the stripped value
   // to keep, because the stack needs its own budget (below).
   const strip = (value: string): string =>
      // eslint-disable-next-line no-control-regex
      value.replace(/[\u0000-\u001f\u007f-\u009f\u2028\u2029]/g, " ");
   const message = error.message ?? "";
   const stack = error.stack ?? "";
   // V8 prefixes the stack with `Name: message`, which is already logged; drop
   // it so a long message does not spend the whole cap and leave no frames.
   const framesOnly = stack.startsWith(`${error.name}: ${message}`)
      ? stack.slice(`${error.name}: ${message}`.length).replace(/^\r?\n/, "")
      : stack;
   // A signed URL's signature or token is masked; its bucket and path stay,
   // for the operator.
   const redact = (value: string): string => redactSecrets(value, "operator");
   logger[level](summary, {
      error: {
         name: error.name,
         message: redact(strip(message)).slice(0, MAX_LOGGED_DETAIL_CHARS),
         stack: redact(strip(framesOnly)).slice(0, MAX_LOGGED_DETAIL_CHARS),
      },
   });
}

/**
 * Machine-readable discriminator on an error response, for callers that branch
 * on which error they got rather than on prose. The router retries a plain 404
 * on another worker; TABLE_NOT_FOUND tells it not to. Absent means no special
 * handling.
 */
export type ErrorReason =
   // 404: no table holds the name a table route was given (a resource that is
   // absent, not a server that does not host it).
   | "TABLE_NOT_FOUND"
   // 424 or 502: a package location (an https, gs:// or s3:// one) could not
   // be fetched. 424: it answered no (nothing is there, or the request or its
   // credential was refused), which a retry does not change until the
   // location or its credential does; the caller re-signs or fixes it. 502:
   // it could not be reached (a 408, 429 or 5xx, a reset, a timeout, a TLS
   // error), which a retry may clear. The message says which.
   | "PACKAGE_FETCH_FAILED"
   // 400: an archive this server will not extract (not a zip, corrupt, or
   // holding a symbolic link). Never retried.
   | "PACKAGE_ARCHIVE_INVALID"
   // 404: the environment, or the package, the request names is not served.
   | "ENVIRONMENT_NOT_FOUND"
   | "PACKAGE_NOT_FOUND"
   // 502: the database could not be reached; the query and model are fine.
   | "CONNECTION_FAILED"
   // 424: the database rejected the connection's credentials.
   | "CONNECTION_AUTH_FAILED"
   // 424: a connection's stored secret could not be decrypted with the
   // configured store secrets keys.
   | "CONNECTION_SECRET_UNREADABLE"
   // 424: the model names a connection the environment does not have.
   | "CONNECTION_NOT_FOUND"
   // 400: the request crashed its connection's database engine; resending it
   // unchanged crashes it again.
   | "CONNECTION_CRASHED_BY_QUERY"
   // 424: the connection's own setup crashes its database engine; the retry
   // and restart rule is on ConnectionSetupCrashedError.
   | "CONNECTION_SETUP_CRASHED"
   // 503: the connection's DuckDB instance is being replaced, or its DuckLake
   // catalog is gone from it (DuckLakeCatalogUnavailableError shares the
   // reason); retry shortly.
   | "CONNECTION_REPLACING"
   // 503: a DuckDB stream returned no rows for duckdb.streamStallTimeoutMs, so
   // its statement was interrupted; retry it, and raise the bound if it repeats.
   | "DUCKDB_STREAM_STALLED"
   // 503: a query read an extract whose destination's catalog could not be
   // read here, with no generation served here before; retry shortly.
   | "EXTRACT_CATALOG_UNREADABLE"
   // 503 (with Retry-After): a query reads an input that no check has judged
   // yet, and its check did not finish in the time a query waits; retry.
   | "INPUT_CHECK_PENDING"
   // 503: the version's contract, or a table that says what callers may see,
   // cannot be read now; `detail.reason` says which. Retry shortly.
   | "CONTRACT_UNAVAILABLE"
   // 503 (with Retry-After): a stored table is expired or not where its
   // connection points, and the query may not run live; a rebuild repairs it.
   | "STORED_TABLE_UNAVAILABLE"
   // 503 (with Retry-After): this server cannot read the manifest that names the
   // version's stored tables, and the query may not run live; try another server.
   | "PACKAGE_MANIFEST_UNAVAILABLE"
   // 503 (no Retry-After): the package's #(extract) declarations could not be
   // read, so a managed connection's routes are refused; a retry fails the
   // same way until the package reloads.
   | "EXTRACT_DECLARATIONS_UNREADABLE"
   // 503: this server cannot reopen the connection until it restarts; other
   // connections, and other replicas, are unaffected.
   | "CONNECTION_UNRECOVERABLE"
   // 503: this server's own database (publisher.db) cannot be reopened;
   // liveness fails, so a supervised server restarts and a retry then succeeds.
   | "STORE_UNRECOVERABLE"
   // 503 (with Retry-After): this server has no room for the request now
   // (its memory limit, its concurrency or dry-run slots); the request itself
   // is fine, so retry it later or elsewhere.
   | "ADMISSION_REFUSED"
   // 503 (no Retry-After): a part of this server is unavailable for now (the
   // package-load worker pool failed, the theme store is initializing); not
   // a limit, so nothing to raise. The message says which part.
   | "UNAVAILABLE"
   // 503 (with Retry-After): this server has not finished its start; /status
   // says how far it is.
   | "SERVER_STARTING"
   // 503, no Retry-After: this server finished draining for shutdown and
   // answers nothing but its probes and metrics; send the request to another
   // replica. Written by the drain guard (health.ts), not ERROR_TABLE.
   | "SERVER_DRAINING"
   // 429: this client passed the opt-in per-client rate limit
   // (`rateLimit`). Written by the limiter (rate_limit.ts), not ERROR_TABLE.
   | "RATE_LIMITED"
   // 401: `auth.bearerTokens` is set and the request carried none of them in
   // `Authorization: Bearer`. Written by listener_auth.ts, not ERROR_TABLE.
   | "UNAUTHENTICATED"
   // 503 (with Retry-After): every database session one connection may open
   // from this server was busy for the whole wait. Scoped to that connection,
   // which the message names: the server's other connections have room.
   | "CONNECTION_POOL_EXHAUSTED"
   // 503 (no Retry-After): the database engine could not finish the query in
   // the memory it may use, or could not spill to disk (a package sandbox
   // cannot). The query is fine. A retry can succeed once other queries
   // sharing the memory finish; a query that alone needs more fails each time.
   | "QUERY_RESOURCES_EXHAUSTED"
   // 503 (with Retry-After): a package load's schema read found one
   // connection's database itself out of room (sessions, memory or time) or
   // lost its session. The database is shared, so another server meets the
   // same database: wait and retry. The message names the connection.
   | "DATABASE_BUSY"
   // 504 (no Retry-After): a package load (a publish, a reload, a boot or
   // watch load) did not finish within packageLoad.timeoutMs, or its compile
   // ran past twice packageLoad.jobTimeoutMs, and was cancelled with nothing
   // committed. The message names the phase it was in and the setting.
   | "PACKAGE_LOAD_TIMEOUT"
   // 403: the object store under an environment-configured data path (a
   // storage destination, a DuckLake catalog's data path) refused the
   // database's read; the query and the model are fine, the operator's
   // storage credentials are not.
   | "STORAGE_ACCESS_DENIED"
   // 403: the object store at a path the query or the model reads itself (a
   // file or table URL) refused access; the fix is the path or the caller's
   // grant to it.
   | "PATH_ACCESS_DENIED"
   // 409: a stored table or an extract the query read is missing a data
   // file in its database's storage; the query and the model are fine, and
   // it answers only once the table is rebuilt: a retry fails the same way.
   | "STORED_DATA_MISSING"
   // 403: a gate (`#(authorize)` or `#(access_filter)`) refused the caller.
   // A gate that could not be decided answers the same; only the metrics and
   // the log tell the two apart.
   | "ACCESS_DENIED"
   // 403: a `where:` the source inherits could not be verified to read the
   // fields it was written against here (the model's own text, not a
   // permission rule); the message gives the reason class, the log the rest.
   | "INHERITED_FILTER_UNVERIFIED"
   // 422: a valid materialization declaration this server will not build;
   // the body's `refusalReason` is its `RefusedSource.reason`.
   | "MATERIALIZATION_REFUSED"
   // 409: a build's `name=`, or a caller's drop of a materialized table
   // (MaterializedTableDropRefusedError), names a table this package does
   // not own.
   | "TABLE_OWNED_ELSEWHERE"
   // 409: who holds that table could not be read, so nothing proves it is
   // this package's.
   | "TABLE_OWNERSHIP_UNVERIFIED"
   // 409: a caller's drop of a materialized table refused because a
   // committed run of the package, a loaded package's binding, or a
   // registered version's manifest names it (the body's `heldBy` says which).
   | "TABLE_IN_USE"
   // 409: an environment update would move a storage destination that
   // published versions read a table in (the body's `affectedVersions`).
   | "DESTINATION_IN_USE"
   // 400: a materialization create's body or build instructions are not a
   // run this package can take (a field of the wrong shape, an unknown
   // source, a table named twice, a ledger entry that does not fit); the
   // message says which. Retrying unchanged fails the same way.
   | "BUILD_INSTRUCTIONS_INVALID"
   // 424: a `contractLocation` a request named (a placement, a manifest
   // bind, a reload) holds no contract, or one that cannot be read: nothing
   // is there, it is a directory or other non-file, it is over the size
   // limit, or it is not a contract. A host starts recovery on it: clear
   // its record, capture again, send again.
   | "CONTRACT_UNREADABLE"
   // 424: inputs.policy is `require`, and this server has no contract that
   // the version's host named. Another server may; ask one, once.
   | "CONTRACT_REQUIRED"
   // 424: a `contractLocation` a request named is not where this server may
   // read one: outside its package storage and every contractLocationRoots
   // root, with a `.`/`..` segment, percent-encoding or a control
   // character, or an https:// link it does not read. Not retried: name a location under an allowed root.
   | "CONTRACT_LOCATION_NOT_ALLOWED"
   // 400: a package-scoped read of a connection's table that the package
   // declares an extract target (`extract-target-introspection`): the
   // database's own table of that name is not the extract. Not retried.
   | "EXTRACT_TARGET_REFUSED"
   // 400: a refinement of an extract's target that its stored copy cannot
   // answer; the message names what it needs in the target's model names.
   | "EXTRACT_REFINEMENT_REFUSED"
   // 400: a `timezone:` query reading a stored zone-dependent truncation of
   // an extract's copy, held in the build's zone; the message and
   // `extract.field` name the field. Not retried.
   | "EXTRACT_TIMEZONE_REFUSED"
   // 400: the extract describe route refuses a DuckDB, DuckLake or
   // MotherDuck connection before anything binds: DuckDB reads files at
   // bind, and the route never reads one. Retrying unchanged fails the same.
   | "EXTRACT_DESCRIBE_ORIGIN_REFUSED"
   // 409: a materialization run conflicts with another run or the package's
   // binding (a run already active, a table another run is writing, an
   // auto-run of a package a host manifest serves).
   | "MATERIALIZATION_CONFLICT"
   // 422: a run's host fence (`buildInstructions.fence`) is older than one
   // this server has recorded for the package: a newer owner exists. Only for
   // a run that sent a fence. Permanent: retrying the same epoch fails the
   // same way.
   | "FENCE_STALE"
   // 409: the package's build plan could not be derived at load; a reload
   // derives it again, a retry does not.
   | "BUILD_PLAN_UNAVAILABLE"
   // 409: a run's instruction names an extract's table for the database its
   // connection led to before an edit. The plan is made again by then, so
   // the caller reads it and instructs from it.
   | "EXTRACT_ORIGIN_CHANGED"
   // 409: the package's skill sets and workflows could not be read at load; a
   // reload reads them again, a retry does not.
   | "SKILL_SETS_UNAVAILABLE"
   // 404: the manifest declares the workflow and the package refuses it; the
   // message is the refusal.
   | "WORKFLOW_NOT_SERVED"
   // 404: the manifest declares no workflow of that name.
   | "WORKFLOW_NOT_DECLARED"
   // 404: the manifest declares the skill set and the package refuses it; the
   // message is the refusal.
   | "SKILL_SET_NOT_SERVED"
   // 404: the manifest declares no skill set of that name.
   | "SKILL_SET_NOT_DECLARED"
   // 409: an index query (`queryClass: index`) on a source that declares a
   // stored table with none ready; it is answered only from that table, so
   // a retry once the table is built succeeds. The body's `unbuiltReason`
   // says why it is not ready.
   | "INDEX_SOURCE_UNBUILT"
   // 409: a query read a source no binding satisfies (docs/inputs.md, §5):
   // an input it reads fails its binding check, or its stored table or
   // extract generation is past its freshness bound (`load-table-expired`).
   | "SOURCE_REFUSED"
   // 424: a strict publish whose inputs fail their binding check (docs/
   // inputs.md, §4), with every finding.
   | "INPUTS_REFUSED"
   // 409: a host's binding-record push no newer than the generation the
   // version has applied (docs/inputs.md, §3, I13); nothing was applied. The
   // same record again, at the generation applied, is answered 200.
   | "INPUTS_GENERATION_STALE"
   // 409: a query read a model file of a published version refused at load
   // because it, or a file it imports, did not compile (docs/inputs.md, §5).
   | "MODEL_REFUSED"
   // 422: a published version refused whole at load because its curation
   // file (`index.malloy`) did not compile (docs/inputs.md, §4).
   | "VERSION_LOAD_REFUSED"
   // A build manifest a request named could not be fetched or bound, and
   // nothing of it was applied (ManifestBindFailedError). The status says
   // whose it is: 400 nothing is at the location, 422 what is there does not
   // parse or is not a build manifest, 503 (with Retry-After) a transient
   // database error a retry may clear, 500 any other server-side failure.
   | "MANIFEST_UNAVAILABLE"
   // 409: a publish to an environment whose version registry is not bound
   // yet (its database row was not written). This server's state, not the
   // request's: retry here once the environment is added; another server
   // would not have the row either.
   | "VERSION_REGISTRY_UNBOUND"
   // 503: the package's build plan is being re-derived after a connection
   // change; retry after the Retry-After seconds.
   | "BUILD_PLAN_REFRESHING"
   // 409: the package is fetched again from the location it was installed
   // from on reload, which would discard the write.
   | "PACKAGE_INSTALLED_FROM_LOCATION"
   // 409: a create-only report write found a file at the path; another name
   // may be free.
   | "FILE_EXISTS"
   // 409: simulated materialization is on (`materialize.simulate`), so the
   // server makes no materialization write; a restart without it does.
   | "SIMULATION_ACTIVE"
   // 403: this process runs as a `build` process (`role`), which serves only the
   // routes a host drives; the request belongs on a serving process.
   | "ROLE_NOT_SERVING"
   // 502: the database answered with fewer rows than it reported, and no row
   // limit cut them (a BigQuery results page cut at its byte size).
   | "RESULT_TRUNCATED"
   // 502: the database answered, but a row does not fit the schema Malloy
   // declared for the result, so the result could not be built; the cause is
   // logged.
   | "RESULT_SHAPE_MISMATCH"
   // Package versions; each is raised only as a PackageVersionError, whose
   // reason fixes its status (see PACKAGE_VERSION_ERROR_STATUS).
   | PackageVersionErrorReason;

/**
 * Why a package-version request was refused. Several share a status code, and
 * the reason is how a caller tells "bump the version" from "the model is
 * broken" or "move latest first".
 */
export type PackageVersionErrorReason =
   | "PACKAGE_VERSION_MISSING"
   | "PACKAGE_VERSION_INVALID"
   | "VERSION_ID_INVALID"
   | "VERSION_NOT_FOUND"
   | "VERSION_CONFLICT"
   | "PACKAGE_IS_VERSIONED"
   | "PACKAGE_NOT_VERSIONED"
   | "VERSION_IS_LATEST"
   | "VERSION_IS_LAST_ACTIVE"
   | "VERSION_BUILDING"
   | "VERSION_NOT_LATEST"
   | "VERSION_ARCHIVED"
   // 400: a malformed request: a package location that is no valid URL,
   // or a manifest bind's body or location no manifest can be at;
   // resending it unchanged fails the same way.
   | "INVALID_REQUEST"
   // A publish whose package name differs only in letter case from a
   // package the environment holds (SD-A6): the two would share a folder on
   // a case-insensitive file system.
   | "PACKAGE_NAME_CASE_CONFLICT"
   // A package or environment delete that could not reclaim what it owns
   // (a warehouse table whose drop failed or whose owner could not be
   // read, or a build still running): nothing was removed, and a retry
   // finishes it (SD-N7, SD-A7, SD-F7).
   | "DELETE_INCOMPLETE"
   // An environment delete whose folder is also another registered
   // environment's (`Prod` and `prod` on a case-insensitive file system):
   // removing it would remove the other's files.
   | "ENVIRONMENT_FOLDER_SHARED"
   // An environment create whose name differs only in letter case from an
   // environment the server holds: on a case-insensitive file system the two
   // would resolve to one directory, and share its files.
   | "ENVIRONMENT_NAME_CASE_CONFLICT"
   // A publish whose package files changed while the version was made
   // plain (a file swapped for a link or another file): nothing was placed,
   // and publishing again reads the files as they are then.
   | "PACKAGE_TREE_CHANGED";

const PACKAGE_VERSION_ERROR_STATUS: Record<PackageVersionErrorReason, number> =
   {
      PACKAGE_VERSION_MISSING: 400,
      PACKAGE_VERSION_INVALID: 400,
      VERSION_ID_INVALID: 400,
      VERSION_NOT_FOUND: 404,
      VERSION_CONFLICT: 409,
      PACKAGE_IS_VERSIONED: 409,
      PACKAGE_NOT_VERSIONED: 409,
      VERSION_IS_LATEST: 409,
      VERSION_IS_LAST_ACTIVE: 409,
      VERSION_BUILDING: 409,
      VERSION_NOT_LATEST: 409,
      VERSION_ARCHIVED: 410,
      INVALID_REQUEST: 400,
      PACKAGE_NAME_CASE_CONFLICT: 409,
      DELETE_INCOMPLETE: 503,
      ENVIRONMENT_FOLDER_SHARED: 409,
      ENVIRONMENT_NAME_CASE_CONFLICT: 409,
      PACKAGE_TREE_CHANGED: 409,
   };

/** A package-version request refused for `reason`, which decides its status. */
export class PackageVersionError extends Error {
   get kind(): "package_version" {
      return "package_version";
   }

   constructor(
      readonly reason: PackageVersionErrorReason,
      message: string,
   ) {
      super(message);
      this.name = "PackageVersionError";
   }

   get status(): number {
      return PACKAGE_VERSION_ERROR_STATUS[this.reason];
   }
}

/**
 * The checks on deleting a version while other versions remain, given
 * whether it is in service, the package's `latest`, and how many versions are
 * in service. Throws the refusal; returns when the delete may go ahead.
 */
export function refuseVersionDelete(
   packageName: string,
   versionId: string,
   inService: boolean,
   latest: string | null,
   activeCount: number,
): void {
   if (latest === versionId) {
      throw new PackageVersionError(
         "VERSION_IS_LATEST",
         `Version ${versionId} is the latest version of package ${packageName}; make another version latest before deleting it.`,
      );
   }
   if (inService && activeCount <= 1) {
      throw new PackageVersionError(
         "VERSION_IS_LAST_ACTIVE",
         `Version ${versionId} is the last version of package ${packageName} in service; delete its archived versions first, or delete the package.`,
      );
   }
}

const FILESYSTEM_ACCESS_DESCRIPTIONS: Record<string, string> = {
   EACCES: "permission denied",
   EPERM: "operation not permitted",
   EROFS: "read-only file system",
   ENOSPC: "no space left on device",
   EDQUOT: "disk quota exceeded",
};

/** The failures above that a full volume or a quota causes, not a permission. */
const OUT_OF_SPACE_CODES = new Set(["ENOSPC", "EDQUOT"]);

/**
 * The refused filesystem access behind `error`, if there is one: the error
 * itself or anything on its `cause` chain that is a Node errno error with an
 * access code. Requiring `syscall` keeps a driver error that merely carries a
 * `code` string from matching.
 */
export function filesystemAccessFailure(
   error: unknown,
): NodeJS.ErrnoException | undefined {
   let current: unknown = error;
   for (let depth = 0; depth < 8 && current instanceof Error; depth++) {
      const errno = current as NodeJS.ErrnoException;
      if (
         typeof errno.code === "string" &&
         errno.code in FILESYSTEM_ACCESS_DESCRIPTIONS &&
         typeof errno.syscall === "string"
      ) {
         return errno;
      }
      current = errno.cause;
   }
   return undefined;
}

/** Whether a full volume or a quota is behind `error`. */
export function isOutOfSpace(error: unknown): boolean {
   const code = filesystemAccessFailure(error)?.code;
   return code !== undefined && OUT_OF_SPACE_CODES.has(code);
}

/**
 * The error to answer with when a failure is about the connection rather than
 * the statement: 502 for an unreachable database, 424 for rejected credentials
 * or a missing connection. Undefined otherwise, keeping the route's status.
 * Credentials win when an error matches both.
 */
export function databaseAccessFailure(
   error: unknown,
):
   | ConnectionAuthError
   | ConnectionFailedError
   | UnconfiguredConnectionError
   | undefined {
   if (
      error instanceof ConnectionAuthError ||
      error instanceof ConnectionFailedError ||
      error instanceof UnconfiguredConnectionError
   ) {
      return error;
   }
   const message = error instanceof Error ? error.message : String(error);
   const kind = classifyDriverError(error);
   if (kind === "auth") return new ConnectionAuthError(message);
   if (kind === "unreachable") return new ConnectionFailedError(message);
   return undefined;
}

/**
 * Postgres class-42 SQLSTATEs that only the caller's SELECT can raise, so the
 * statement, not the connection, is wrong.
 *
 * An allowlist rather than the whole class: 42501 (insufficient_privilege, also
 * raised at session startup), the generic 42000, and DDL rejections (raised by
 * admin-authored setupSQL) are not the caller's fault and must stay a 502 that
 * pages.
 */
const POSTGRES_STATEMENT_SQLSTATES = new Set([
   "42601", // syntax_error
   "42703", // undefined_column
   "42P01", // undefined_table
   "42883", // undefined_function
   "42704", // undefined_object: a type in a cast
   "42P02", // undefined_parameter
   "42702", // ambiguous_column
   "42725", // ambiguous_function
   "42P09", // ambiguous_alias
   "42P10", // invalid_column_reference
   "42804", // datatype_mismatch
   "42846", // cannot_coerce
   "42803", // grouping_error
   "42P20", // windowing_error
   "42P18", // indeterminate_datatype
   "42P19", // invalid_recursion
   "42712", // duplicate_alias
   "42701", // duplicate_column: CREATE TEMPORARY TABLE AS with two `a`s
   "42602", // invalid_name
   "42622", // name_too_long
   "42809", // wrong_object_type
   "42P21", // collation_mismatch
   "42P22", // indeterminate_collation
]);
const POSTGRES_UNDEFINED_TABLE = "42P01";

/**
 * SQLSTATEs outside class 42 that only the statement raises (#1405): the rows
 * it reads refuse an operation it asks for (class 22: a cast of a value the
 * type does not take, a division by zero, a number or a date out of range),
 * a scalar subquery returns more than one row (21000), or the statement is
 * too complex to run (54001). Rows that arrive later fail a model that
 * compiled, as a dropped column does. None is the connection's fault: the
 * only setup SQL a Postgres session runs is Publisher's own (its statement
 * timeout and lane settings), and a Snowflake session runs none.
 *
 * A failure in a session's setup is never read as the statement's, whatever
 * its code ({@link markSessionSetupFailure}, #2664): it stays the 502 of the
 * connection's fault.
 *
 * Read from Postgres's `code` and from Snowflake's `sqlState` (its `code` is
 * its own error number). Left out: 0A000 (feature_not_supported), which a
 * setting such as a serializable isolation level on a hot standby raises on
 * the caller's statement, and the generic 22000 and 42000, which Snowflake
 * also answers for a session with no current database and for compilation
 * errors at large (two of which it names by its own code instead,
 * {@link SNOWFLAKE_STATEMENT_CODES}).
 */
const STATEMENT_DATA_SQLSTATES = new Set([
   "22P02", // invalid_text_representation: Postgres's cast of a bad value
   "22018", // invalid_character_value_for_cast: Snowflake's and Postgres's
   "22012", // division_by_zero
   "22003", // numeric_value_out_of_range
   "22007", // invalid_datetime_format
   "22008", // datetime_field_overflow
   "21000", // cardinality_violation: a scalar subquery's second row
   "54001", // statement_too_complex
]);

/**
 * Errors a database session's setup raised, before the caller's statement ran
 * (#2664): Postgres's `connectionSetup` (its time zone, Publisher's own
 * setupSQL) and lane settings, and a DuckDB connection's baseline and
 * author-written setupSQL. The setup is the connection's, so whatever SQLSTATE
 * it carries, {@link statementRejection} leaves it to the 502 that pages.
 *
 * SQL Server is not covered: Malloy's connector sends the connection's
 * setupSQL in the same batch as the statement, so a failure in it cannot be
 * told from the statement's. Extend statementRejection to SQL Server only
 * once that setup runs on its own.
 */
const SESSION_SETUP = Symbol("publisher.sessionSetupFailure");

/**
 * Mark `error` as raised by a session's setup, and return it, to rethrow.
 * The mark is on the error itself, a driver's own instance: a thrown
 * non-object, or a frozen error, is returned unmarked.
 */
export function markSessionSetupFailure<T>(error: T): T {
   if (
      typeof error === "object" &&
      error !== null &&
      Object.isExtensible(error)
   ) {
      Object.defineProperty(error, SESSION_SETUP, { value: true });
   }
   return error;
}

/** Whether `error`, or anything in its cause chain, a session's setup raised. */
export function isSessionSetupFailure(error: unknown): boolean {
   for (const current of causeChain(error)) {
      if ((current as { [SESSION_SETUP]?: unknown })[SESSION_SETUP] === true) {
         return true;
      }
   }
   return false;
}

/** snowflake-sdk's error for a statement the warehouse failed: `sqlState` is the SQLSTATE. */
const SNOWFLAKE_STATEMENT_FAILED = "OperationFailedError";

/**
 * Snowflake's SQLSTATE for any SQL compilation error. It is also what a
 * session with no current database answers, so it is read only with one of
 * {@link SNOWFLAKE_STATEMENT_CODES}.
 */
const SNOWFLAKE_COMPILATION_SQLSTATE = "42000";

/**
 * Snowflake's own error codes, in `code`, for a statement it could not compile
 * that only the statement can fix (#2663), as Snowflake's documentation words
 * them: `001003 (42000): SQL compilation error: syntax error line <n> at
 * position <m> unexpected '<string>'.` and `000904 (42000): SQL compilation
 * error: error line <n> at position <m> invalid identifier '<name>'`. Never
 * 002003, "does not exist or not authorized", which can be the connection's
 * own database or schema ({@link snowflakeObjectMissing}).
 */
const SNOWFLAKE_STATEMENT_CODES = new Set([
   "001003", // syntax error
   "000904", // invalid identifier: a column the statement names
]);

/**
 * The one wording of 42P01 that means a table is physically absent. Postgres
 * raises the same code for `missing FROM-clause entry for table "x"` -- an
 * alias the statement never declared, with every real table present -- and
 * answering that 404 TABLE_NOT_FOUND would tell the router a table is gone.
 */
const POSTGRES_RELATION_MISSING = /^relation ".*" does not exist$/;

/**
 * The error to answer with when Postgres rejected the caller's statement:
 * 404 TABLE_NOT_FOUND for a missing table (so the router does not retry it
 * elsewhere), otherwise 400 with the driver's message, which names only the
 * caller's own identifiers, or, for a value the statement read that a cast
 * refused, that value. Undefined for anything else.
 *
 * Code and message come from the same error in the `cause` chain, since a
 * wrapper's text was never vetted. FATAL/PANIC is skipped: it ends the
 * session and is never raised by the caller's SELECT. So is an error the
 * session's setup raised ({@link markSessionSetupFailure}): the setup is the
 * connection's.
 *
 * Postgres by SQLSTATE; Snowflake by its `sqlState`, for the codes in
 * {@link STATEMENT_DATA_SQLSTATES} (its 42S02 also means "not authorized"),
 * and its 42000, which is any compilation error, only for the codes in
 * {@link SNOWFLAKE_STATEMENT_CODES}; MySQL's driver loses it.
 * BigQuery by its job error's `reason`: `invalidQuery` is a statement it
 * could not parse or resolve (a syntax error, a reserved word as an alias,
 * an unknown name), answered 400 with its message; every other reason
 * (access, a missing table, quota) keeps its status.
 * Snowflake's missing object is read by its own `code` instead, in
 * {@link snowflakeObjectMissing}.
 */
export function statementRejection(
   error: unknown,
): InvalidArgumentError | TableNotFoundError | undefined {
   if (isSessionSetupFailure(error)) return undefined;
   for (const current of causeChain(error)) {
      const { code, severity } = current as Error & {
         code?: unknown;
         severity?: unknown;
      };
      if (severity === "FATAL" || severity === "PANIC") return undefined;
      if (isBigQueryInvalidQuery(current)) {
         return new InvalidArgumentError(current.message);
      }
      if (snowflakeStatementData(current)) {
         return statementDataRejection(current.message);
      }
      if (snowflakeStatementRejected(current)) {
         return new InvalidArgumentError(current.message);
      }
      if (
         typeof code !== "string" ||
         !(
            POSTGRES_STATEMENT_SQLSTATES.has(code) ||
            STATEMENT_DATA_SQLSTATES.has(code)
         )
      ) {
         continue;
      }
      const message = current.message;
      if (STATEMENT_DATA_SQLSTATES.has(code)) {
         return statementDataRejection(message);
      }
      return code === POSTGRES_UNDEFINED_TABLE &&
         POSTGRES_RELATION_MISSING.test(message)
         ? new TableNotFoundError(message)
         : new InvalidArgumentError(message);
   }
   return undefined;
}

/** What the access record says for an error {@link isStatementDataRejection} names. */
export const STATEMENT_DATA_RECORDED_TEXT =
   "The database refused a value the statement read.";

function statementDataRejection(message: string): InvalidArgumentError {
   return new StatementDataRejection(message);
}

/** Whether `error` is a 400 for a statement the rows it read refused (#1405). */
export function isStatementDataRejection(error: unknown): boolean {
   return error instanceof StatementDataRejection;
}

/** Whether `error` is Snowflake failing the statement over the data it read. */
function snowflakeStatementData(error: Error): boolean {
   const { sqlState } = error as Error & { sqlState?: unknown };
   return (
      error.name === SNOWFLAKE_STATEMENT_FAILED &&
      typeof sqlState === "string" &&
      STATEMENT_DATA_SQLSTATES.has(sqlState)
   );
}

/** Whether `error` is Snowflake failing to compile the statement itself (#2663). */
function snowflakeStatementRejected(error: Error): boolean {
   const { code, sqlState } = error as Error & {
      code?: unknown;
      sqlState?: unknown;
   };
   return (
      error.name === SNOWFLAKE_STATEMENT_FAILED &&
      sqlState === SNOWFLAKE_COMPILATION_SQLSTATE &&
      typeof code === "string" &&
      SNOWFLAKE_STATEMENT_CODES.has(code)
   );
}

/** Whether `error` is BigQuery's rejection of the statement itself. */
function isBigQueryInvalidQuery(error: Error): boolean {
   const errors = (error as Error & { errors?: unknown }).errors;
   return (
      Array.isArray(errors) &&
      errors.some(
         (e) =>
            typeof e === "object" &&
            e !== null &&
            (e as { reason?: unknown }).reason === "invalidQuery",
      )
   );
}

/**
 * Snowflake's error code for "Table/Schema/Database 'X' does not exist or not
 * authorized", as its server sends it in `code`. Snowflake gives the same
 * answer for an object that is absent and for one the role cannot see, on
 * purpose, so this cannot tell them apart. Neither is a fault in the
 * connection: the warehouse answered, and asking again, here or on another
 * worker, gets the same answer.
 */
const SNOWFLAKE_OBJECT_MISSING = "002003";

/** The object Snowflake named, as `<Kind> '<name>'`. */
const SNOWFLAKE_OBJECT_MISSING_NAME =
   /\b(Object|Table|View|Schema|Database) '([^']*)' does not exist or not authorized/;

/** The database and schema a Snowflake connection's config names. */
export interface SnowflakeHome {
   database?: string | null;
   schema?: string | null;
}

/** An identifier compared as Snowflake resolves an unquoted one: without quotes or case. */
function snowflakeIdentifier(name: string): string {
   return name.replace(/"/g, "").toUpperCase();
}

/**
 * The parts of a dotted Snowflake name. A dot inside a quoted part
 * (`DB."FINANCE.EU"`) belongs to that part.
 */
function snowflakeNameParts(name: string): string[] {
   return name.match(/"(?:[^"]|"")*"|[^.]+/g) ?? [name];
}

/**
 * Whether Snowflake named the connection's own database or schema, which every
 * request on the connection reads. A schema arrives qualified (`DB.S`) or bare.
 * Compared without case, so a near miss leans to the 502 that pages.
 *
 * Only a schema the config names is home. A connection that names a database
 * but no schema reads Snowflake's implicit `PUBLIC`, which is not treated as
 * home, so losing it answers 404.
 */
function namesSnowflakeHome(
   kind: string,
   name: string,
   home: SnowflakeHome | undefined,
): boolean {
   if (!home) return false;
   const same = (a: string, b: string | null | undefined) =>
      !!b && snowflakeIdentifier(a) === snowflakeIdentifier(b);
   if (kind === "Database") return same(name, home.database);
   if (kind !== "Schema") return false;
   const parts = snowflakeNameParts(name);
   if (!same(parts[parts.length - 1], home.schema)) return false;
   return parts.length === 1 || same(parts[0], home.database);
}

/**
 * 404 TABLE_NOT_FOUND when Snowflake answered that an object the request names
 * does not exist or the connection's role may not see it. Undefined for
 * anything else.
 *
 * Undefined, too, when the object is the connection's own database or schema
 * (`home`, from its config), so the failure stays a 502 that pages, as
 * Postgres's 42501 and BigQuery's "Access Denied" do. A role that lost USAGE on
 * it, or a dropped database, breaks every request on the connection: an
 * outage, not one caller's mistyped name. What is left: when Snowflake names a
 * table inside the home schema instead, this cannot tell a mistyped table from
 * a revoked one, and answers 404.
 *
 * The message is rebuilt from the object's kind and name, rather than passed
 * on: Snowflake can add text about the connection's own role, which is not the
 * caller's to read. The name is usually one the caller sent, but not always:
 * an object a view reads, when Snowflake fails while expanding the view, is
 * named too.
 */
export function snowflakeObjectMissing(
   error: unknown,
   home?: SnowflakeHome,
): TableNotFoundError | undefined {
   for (const current of causeChain(error)) {
      const { code } = current as Error & { code?: unknown };
      if (code !== SNOWFLAKE_OBJECT_MISSING) continue;
      const named = SNOWFLAKE_OBJECT_MISSING_NAME.exec(current.message);
      if (named && namesSnowflakeHome(named[1], named[2], home)) {
         return undefined;
      }
      const subject = named ? `${named[1]} '${named[2]}'` : "The object";
      return new TableNotFoundError(
         `${subject} does not exist, or the connection's role is not authorized to use it.`,
      );
   }
   return undefined;
}

/**
 * One line naming a refused filesystem access, in Node's own shape
 * (`EACCES: permission denied, mkdir '/x'`), built from the errno's fields.
 */
export function describeFilesystemAccessFailure(
   errno: NodeJS.ErrnoException,
): string {
   const code = errno.code ?? "";
   const target = errno.path ? ` '${errno.path}'` : "";
   return `${code}: ${FILESYSTEM_ACCESS_DESCRIPTIONS[code] ?? code}, ${errno.syscall}${target}`;
}

/**
 * `error`, with `path` set to `target` when it is a Node errno error that names
 * none: a write to an open file fails at `write`, whose error carries no path,
 * so the answer could not say which file it was.
 */
export function withFilesystemPath(error: unknown, target: string): unknown {
   const errno = error as NodeJS.ErrnoException;
   if (
      error instanceof Error &&
      typeof errno.code === "string" &&
      typeof errno.syscall === "string" &&
      errno.path === undefined
   ) {
      errno.path = target;
   }
   return error;
}

/**
 * `error.message`, followed by the refused filesystem access that caused it
 * when the message does not already name it. For records that keep only a
 * message, like a /status loadErrors entry.
 */
export function messageWithFilesystemCause(error: unknown): string {
   const message = error instanceof Error ? error.message : String(error);
   const access = filesystemAccessFailure(error);
   if (!access || message.includes(access.code ?? "")) return message;
   return `${message}: ${describeFilesystemAccessFailure(access)}`;
}

/** The errno fields of `error`, for a wire shape that keeps only what it names. */
export function errnoWireFields(
   error: Error,
): { code: string; syscall?: string; path?: string } | undefined {
   const { code, syscall, path } = error as NodeJS.ErrnoException;
   if (typeof code !== "string") return undefined;
   return {
      code,
      ...(typeof syscall === "string" ? { syscall } : {}),
      ...(typeof path === "string" ? { path } : {}),
   };
}

/**
 * The 4xx status of a request body body-parser refused (too large, malformed
 * JSON, unsupported charset). Its errors are http-errors, not this module's
 * classes: they carry a `type` such as `entity.too.large`, a `status`, and
 * `expose: true` for a message safe to return.
 */
function bodyParserClientStatus(error: Error): number | undefined {
   const e = error as { type?: unknown; status?: unknown; expose?: unknown };
   if (typeof e.type !== "string" || e.expose !== true) return undefined;
   const status = e.status;
   return typeof status === "number" && status >= 400 && status < 500
      ? status
      : undefined;
}

/**
 * `unserializable` is distinct from `bytes`: the response could not become
 * JSON at all, which may happen under a raised cap (the engine's own string
 * limit can be lower), so alerts must not conflate the two.
 */
export type QueryCapType = "rows" | "bytes" | "unserializable";

/**
 * Whether a caller may send a failed request again, and where: the body's
 * `retry`, beside `scope`. A router or a host decides on these two, never on
 * `reason`.
 *
 * - `none`: do not send it again, here or to another copy, until something
 *   changes: the request, the package, a credential, the configuration, or,
 *   with `scope: copy`, this copy's state, which an operator settles.
 * - `same_target`: the same request to the same target can succeed later
 *   (after `Retry-After`, when the answer sends one). With `scope: copy`,
 *   another copy may answer it sooner.
 * - `other_replica`: this copy cannot answer it now; send it to another copy.
 */
export type ErrorRetry = "none" | "same_target" | "other_replica";

/**
 * Whose the failure is: the body's `scope`. `copy`: this copy's own state
 * (its memory, its sessions, its disk, a load only it ran), so another copy
 * may answer differently. `all`: the request, the package or a dependency
 * every copy shares (the database, the object store), so every copy answers
 * the same.
 */
export type ErrorScope = "copy" | "all";

/**
 * The fields an error's HTTP body carries beside `reason`, under their v0
 * names. MCP errors carry the same fields as their `details`.
 */
export interface ErrorDetailFields {
   /** With `MATERIALIZATION_REFUSED`: the refusal's `RefusedSource.reason`. */
   refusalReason?: string;
   /** With `INDEX_SOURCE_UNBUILT`: why the source's table is not ready. */
   unbuiltReason?: IndexSourceUnbuiltReason;
   /** With an `EXTRACT_*` reason: the extract that refused the query. */
   extract?: ExtractUnavailableDetails;
   /** With `SOURCE_REFUSED` or `MODEL_REFUSED`: the finding that refused it. */
   finding?: LoadFinding;
   /** With `INPUTS_REFUSED` or `VERSION_LOAD_REFUSED`: the load's findings. */
   inputFindings?: LoadFinding[];
   /** With `INPUTS_GENERATION_STALE`: the generation the version has applied. */
   appliedGeneration?: number;
   /** On the 404 of a version with no whole contract: the inputs in the way. */
   missingInputs?: readonly MissingInputAnswer[];
   /** With `CONTRACT_UNREADABLE` or `CONTRACT_UNAVAILABLE`: which of its causes. */
   detail?: { reason: string };
   /** A refused package's `#(extract)` declaration findings. */
   extractFindings?: ExtractDeclarationFinding[];
   /** Query text that does not compile: the compiler's located problems. */
   problems?: ReturnType<typeof toQueryTextProblem>[];
   /** A 413 for a result over a cap: which cap. */
   capType?: QueryCapType;
   /** With `CONNECTION_POOL_EXHAUSTED`: the session broker's account of the wait. */
   pool?: SessionPoolExhaustion;
   /** With `QUERY_RESOURCES_EXHAUSTED`: why the query did not fit. */
   cause?: QueryResourcesExhaustedCause;
   /** With `TABLE_IN_USE`: what on this server holds the table. */
   heldBy?: TableHeldBy;
   /** With `DESTINATION_IN_USE`: the published versions that read through a destination the request would move. */
   affectedVersions?: AffectedVersion[];
   /** With `MATERIALIZATION_CONFLICT` for the single active run: its id. */
   activeMaterializationId?: string;
   /** With `activeMaterializationId`: the version that run builds, if any. */
   activeVersion?: string;
}

/** What {@link internalErrorToHttpError} answers with. */
export interface HttpErrorAnswer {
   status: number;
   /** Headers to send with it, when the error's mapping names any. */
   headers?: Record<string, string>;
   json: {
      code: number;
      message: string;
      reason?: ErrorReason;
      /** Whether to send the request again, and where; see {@link ErrorRetry}. */
      retry: ErrorRetry;
      /** Whose the failure is; see {@link ErrorScope}. */
      scope: ErrorScope;
   } & ErrorDetailFields;
}

/**
 * Map an error to the HTTP response it answers with. `log: false` classifies
 * without logging, for a caller that only needs the status and leaves the
 * response, and its log line, to the route handler. `onLogged` is called when
 * the mapping logged the error itself, so a route logs only what it did not.
 *
 * The answer is the {@link ERROR_TABLE} row for the error's {@link errorKind}.
 */
export function internalErrorToHttpError(
   error: Error,
   options: { log?: boolean; onLogged?: () => void } = {},
): HttpErrorAnswer {
   // The one place an error becomes a body: every string in it is redacted
   // here, so no row and no message can forget to.
   const answer = mappedHttpError(error, options);
   return { ...answer, json: redactSecretsDeep(answer.json) };
}

function mappedHttpError(
   error: Error,
   { log = true, onLogged }: { log?: boolean; onLogged?: () => void },
): HttpErrorAnswer {
   const logInternal: typeof logInternalFailure = (...args) => {
      if (!log) return;
      logInternalFailure(...args);
      onLogged?.();
   };
   if (log) countDuckDBRefusal(error);
   const row = errorMapping(error);
   const logged = resolve(row.log, error);
   if (logged) logInternal(logged.summary, error, logged.level);
   const status = resolve(row.status, error);
   const message = answeredMessage(error);
   const headers = row.headers?.(error);
   const fields = errorDetailFields(error);
   // A compile failure's body is its problems alone, with no reason.
   const answer = row.problems
      ? httpError(status, message, errorRetry(error), errorScope(error))
      : httpError(
           status,
           message,
           errorRetry(error),
           errorScope(error),
           errorReason(error),
        );
   Object.assign(answer.json, fields);
   return headers ? { ...answer, headers } : answer;
}

/**
 * The message `error`'s table row answers with: the row's own, or the
 * error's text when the row has none. Every transport answers with it.
 */
export function answeredMessage(error: Error): string {
   const row = errorMapping(error);
   return row.message === undefined
      ? error.message
      : resolve(row.message, error);
}

/**
 * The text an internal failure answers with on a transport that has no
 * status to carry (MCP), as the HTTP mapping answers it: the table row's
 * message, with what it withholds logged under `<summary> during <operation>`.
 * A thrown non-Error answers the generic message.
 */
export function internalFailureText(
   error: unknown,
   operation: string,
   { log = true }: { log?: boolean } = {},
): string {
   const failure = error instanceof Error ? error : new Error(String(error));
   const row = error instanceof Error ? errorMapping(error) : UNHANDLED;
   const logged = resolve(row.log, failure);
   if (logged && log) {
      logInternalFailure(
         `${logged.summary} during ${operation}`,
         failure,
         logged.level,
      );
   }
   return error instanceof Error
      ? answeredMessage(error)
      : GENERIC_INTERNAL_MESSAGE;
}

/**
 * What a refused filesystem access answers: which access, and what to fix.
 * The path names the server's own layout, which the operator needs.
 */
function filesystemAccessMessage(error: Error): string {
   const access = filesystemAccessFailure(error)!;
   const described = describeFilesystemAccessFailure(access);
   const outOfSpace = OUT_OF_SPACE_CODES.has(access.code ?? "");
   if (error instanceof WriteRollbackFailedError) {
      // The new text landed and putting the old back failed: fixing the
      // volume does not undo the write, so the reload-and-check
      // instructions stay.
      return (
         `${error.message} The restore failed (${described}). ` +
         (outOfSpace
            ? `Free space on that volume, or raise its quota, before reloading.`
            : `Give the user the server runs as access to it before reloading.`)
      );
   }
   if (outOfSpace) {
      return (
         `The server ran out of space writing a path it needs (${described}). ` +
         `Free space on that volume, or raise its quota, and retry.`
      );
   }
   return (
      `The server cannot access a path it needs (${described}). ` +
      `Give the user the server runs as access to it.`
   );
}

/**
 * What a filesystem failure logs. A failed rollback is logged where the
 * rollback failed, so it is not logged again here.
 */
function filesystemAccessLog(error: Error): LogLine | undefined {
   if (error instanceof WriteRollbackFailedError) return undefined;
   const access = filesystemAccessFailure(error)!;
   return OUT_OF_SPACE_CODES.has(access.code ?? "")
      ? { summary: "Filesystem out of space", level: "warn" }
      : { summary: "Filesystem access refused", level: "warn" };
}

/**
 * The fields beside `reason` an error's mapping gives it, or undefined when
 * it gives none: the HTTP body's, and an MCP error's `details`.
 */
export function errorDetailFields(
   error: unknown,
): ErrorDetailFields | undefined {
   const row = errorMapping(error);
   const e = error as Error;
   const fields: ErrorDetailFields = {};
   const refusalReason = row.refusalReason?.(e);
   if (refusalReason !== undefined) fields.refusalReason = refusalReason;
   const unbuiltReason = row.unbuiltReason?.(e);
   if (unbuiltReason !== undefined) fields.unbuiltReason = unbuiltReason;
   const extract = row.extract?.(e);
   if (extract !== undefined) fields.extract = extract;
   const finding = row.finding?.(e);
   if (finding !== undefined) fields.finding = finding;
   const inputFindings = row.inputFindings?.(e);
   if (inputFindings !== undefined) fields.inputFindings = inputFindings;
   const appliedGeneration = row.appliedGeneration?.(e);
   if (appliedGeneration !== undefined) {
      fields.appliedGeneration = appliedGeneration;
   }
   const missingInputs = row.missingInputs?.(e);
   if (missingInputs !== undefined) fields.missingInputs = missingInputs;
   const detail = row.detail?.(e);
   if (detail !== undefined) fields.detail = detail;
   const extractFindings = row.extractFindings?.(e);
   if (extractFindings !== undefined) {
      fields.extractFindings = [...extractFindings];
   }
   if (row.problems) fields.problems = row.problems(e);
   const capType = row.capType?.(e);
   if (capType !== undefined) fields.capType = capType;
   if (e instanceof ConnectionPoolExhaustedError && e.pool) {
      fields.pool = { ...e.pool };
   }
   const cause = row.cause?.(e);
   if (cause !== undefined) fields.cause = cause;
   const heldBy = row.heldBy?.(e);
   if (heldBy !== undefined) fields.heldBy = { ...heldBy };
   const affectedVersions = row.affectedVersions?.(e);
   if (affectedVersions !== undefined) {
      fields.affectedVersions = affectedVersions.map((v) => ({ ...v }));
   }
   const active = row.active?.(e);
   if (active !== undefined) {
      fields.activeMaterializationId = active.materializationId;
      if (active.version !== undefined) {
         fields.activeVersion = active.version;
      }
   }
   return Object.keys(fields).length > 0 ? fields : undefined;
}

function resolve<E, T>(value: T | ((error: E) => T), error: E): T {
   return typeof value === "function"
      ? (value as (error: E) => T)(error)
      : value;
}

function httpError(
   code: number,
   message: string,
   retry: ErrorRetry,
   scope: ErrorScope,
   reason?: ErrorReason,
): HttpErrorAnswer {
   return {
      status: code,
      json: {
         code,
         message: message,
         // Omitted rather than undefined, so reason-less bodies have no key.
         ...(reason ? { reason } : {}),
         retry,
         scope,
      },
   };
}

/**
 * A publish to an environment whose version registry is not bound yet (its
 * database row was not written): answered 409 `VERSION_REGISTRY_UNBOUND`,
 * since a publish from a location is always a version and this environment
 * cannot record one until it is added. Not a 503: another server would not
 * have that row either.
 */
export class VersionRegistryUnboundError extends Error {
   get kind(): "version_registry_unbound" {
      return "version_registry_unbound";
   }

   constructor(environmentName: string) {
      super(
         `Environment ${environmentName} has no version registry bound yet, so it cannot publish a package version. Retry once the environment is added; if it persists, check the server log for why its database row was not written.`,
      );
      this.name = "VersionRegistryUnboundError";
   }
}

/** A loaded package whose build plan could not be derived at load. */
export class BuildPlanUnavailableError extends Error {
   get kind(): "build_plan_unavailable" {
      return "build_plan_unavailable";
   }

   constructor(message: string) {
      super(message);
      this.name = "BuildPlanUnavailableError";
   }
}

/**
 * A run's instructions name extracts' tables as a plan from before a
 * connection edit named them, for the database the connection led to then.
 * The plan was made again before this is thrown.
 */
export class ExtractOriginChangedError extends Error {
   get kind(): "extract_origin_changed" {
      return "extract_origin_changed";
   }

   constructor(addresses: readonly string[]) {
      super(
         `buildInstructions name ${addresses.join(", ")}, made for a database that a connection no longer leads to. Nothing was started. Read the build plan again and instruct the addresses it names.`,
      );
      this.name = "ExtractOriginChangedError";
   }
}

/** 409: the package's skill sets and workflows could not be read at load; the models still serve and the sets and workflows are not absent, until it reloads. */
export class SkillSetsUnavailableError extends Error {
   get kind(): "skill_sets_unavailable" {
      return "skill_sets_unavailable";
   }

   constructor(message: string) {
      super(message);
      this.name = "SkillSetsUnavailableError";
   }
}

/**
 * A package's build plan is being re-derived after a connection change and
 * the wait for it passed its cap, or it has not decided an extract a query
 * reads: answered 503 with Retry-After, rather than
 * holding the request until the re-derivation finishes.
 */
export class BuildPlanRefreshingError extends Error {
   get kind(): "build_plan_refreshing" {
      return "build_plan_refreshing";
   }

   /** Seconds a caller should wait before retrying, sent as Retry-After. */
   readonly retryAfterSeconds = 5;

   constructor(message: string) {
      super(message);
      this.name = "BuildPlanRefreshingError";
   }
}

export class BadRequestError extends Error {
   get kind(): BadRequestKind {
      return "bad_request";
   }

   constructor(message: string, options?: ErrorOptions) {
      super(message, options);
   }
}

/**
 * A request whose statement crashed its connection's DuckDB instance (an
 * INTERNAL or FATAL error). A 400, so no router reruns it on another replica:
 * every run of it takes a connection down.
 */
export class DuckDBQueryCrashedError extends BadRequestError {
   override get kind(): "duckdb_query_crashed" {
      return "duckdb_query_crashed";
   }
}

/**
 * A materialization create's body or build instructions that no run of this
 * package can take: a field of the wrong shape, an unknown `sourceEntityId`,
 * a table named twice, a ledger entry that does not fit. 400 with `reason:
 * BUILD_INSTRUCTIONS_INVALID`; the message says which.
 */
export class BuildInstructionsInvalidError extends BadRequestError {
   override get kind(): "build_instructions_invalid" {
      return "build_instructions_invalid";
   }
}

/**
 * A `contractLocation` that holds no contract, or one that cannot be read
 * (docs/inputs.md, §2): nothing is at it, it is a directory or other
 * non-file, it is over the size limit, or what is there is not a contract.
 * 424 with `reason: CONTRACT_UNREADABLE`; the message says which. A
 * malformed location is a plain 400.
 */
export class ContractLocationUnreadableError extends BadRequestError {
   override get kind(): "contract_unreadable" {
      return "contract_unreadable";
   }

   constructor(
      message: string,
      /** The body's `detail.reason`: what is wrong with what the request names. */
      readonly why?: "not_found" | "hash_mismatch" | "format_unsupported",
   ) {
      super(message);
   }
}

/**
 * A `contractLocation` outside where this server may read one (docs/
 * inputs.md, §2): not under its package storage or a `contractLocationRoots`
 * root, holding a `.` or `..` segment, percent-encoding or a control
 * character, or an `https://` link it does not read. 424 with `reason:
 * CONTRACT_LOCATION_NOT_ALLOWED`; the message says why. Nothing is read.
 */
export class ContractLocationNotAllowedError extends BadRequestError {
   override get kind(): "contract_location_not_allowed" {
      return "contract_location_not_allowed";
   }
}

/**
 * The extract describe route refuses a DuckDB-family origin (DuckDB,
 * DuckLake, MotherDuck) before anything binds. 400 with `reason`
 * `EXTRACT_DESCRIBE_ORIGIN_REFUSED`; the message names the file the SQL
 * reads, when its parse finds one.
 */
export class ExtractDescribeOriginRefusedError extends BadRequestError {
   override get kind(): "extract_describe_origin_refused" {
      return "extract_describe_origin_refused";
   }
}

/** One `#(extract)` declaration finding a package's load failed on. */
export interface ExtractDeclarationFinding {
   code: string;
   modelPath: string;
   /** 1-based line of the declaration, when it has one. */
   line?: number;
   message: string;
   /**
    * The connection the finding is about, when it names one: for
    * `extract-destination-unconfigured`, the connection `into=` names.
    */
   connection?: string;
   /** The target the declaration's `into=` names, when it has one. */
   into?: { connection: string; table: string };
   /**
    * For an operator, what the message leaves out, in full: for an origin
    * that could not describe the extract's query, the connection, the
    * query as sent and the warehouse's error.
    */
   detail?: string;
}

/**
 * A published version whose files this server refuses as they are, so that no
 * load can serve it. A plain 400; the message says why.
 */
export class VersionRefusedError extends BadRequestError {
   override get kind(): "version_refused" {
      return "version_refused";
   }
}

/**
 * A package's `#(extract)` declarations cannot be bound: its load fails,
 * the author's to fix. 400 with `extractFindings`, each finding the
 * message lists, in its order.
 */
export class ExtractDeclarationsRefusedError extends BadRequestError {
   override get kind(): "extract_declarations_refused" {
      return "extract_declarations_refused";
   }

   constructor(
      message: string,
      readonly findings: readonly ExtractDeclarationFinding[],
   ) {
      super(message);
   }
}

/**
 * A build refused before it wrote, because its table's `name=` is held by
 * something that is not this package's (`table_owned_elsewhere`), or by
 * something it cannot read (`table_ownership_unverified`). 409 with
 * `reason` `TABLE_OWNED_ELSEWHERE` or `TABLE_OWNERSHIP_UNVERIFIED`, as a
 * drop refused for the same reasons answers. `code` is the snake_case code a
 * run's failure record carries (an open string).
 */
/**
 * A package-scoped read of a table's columns, collations or stats on a
 * connection the package extracts into, refused because the table is one of
 * the package's declared extract targets in `main`
 * (`extract-target-introspection`): the package reads it only from its
 * extract, and the database's own table of that name is not the extract.
 * 400 with `reason` `EXTRACT_TARGET_REFUSED`; never retried.
 */
export class ExtractTargetRefusedError extends BadRequestError {
   override get kind(): "extract_target_refused" {
      return "extract_target_refused";
   }
}

/**
 * A query refining or reshaping a call of an extract's target that its
 * stored copy cannot answer (docs/extracts.md, "Refinements"). 400 with
 * `reason` `EXTRACT_REFINEMENT_REFUSED`; the message names what the
 * refinement needs in the target's model names, never the re-root or a
 * physical table. The query is never answered live.
 */
export class ExtractRefinementRefusedError extends BadRequestError {
   override get kind(): "extract_refinement_refused" {
      return "extract_refinement_refused";
   }

   /**
    * With `declaredBy`, `detail` is what the refinement needs, and the
    * message is the contract's (`EXTRACT_REFINEMENT_REFUSED: the extract
    * into <target> (<what> in <file>) cannot answer: …`), the body carrying
    * `extract`; without, `detail` is the whole message (a refusal that names
    * no one target).
    */
   constructor(
      detail: string,
      readonly declaredBy?: ExtractDeclaredBy,
   ) {
      super(
         declaredBy
            ? extractRefusalMessage(
                 "EXTRACT_REFINEMENT_REFUSED",
                 declaredBy,
                 detail,
              )
            : detail,
      );
   }

   /** The error body's `extract`, when the refusal names its target. */
   details(): ExtractUnavailableDetails | undefined {
      return this.declaredBy ? detailsOf(this.declaredBy) : undefined;
   }
}

/**
 * A query that sets `timezone:` (its own, or a source's) and reads a stored
 * zone-dependent truncation of an extract's copy (a `ts.day` its build held
 * in the build's zone), which cannot be carried to read time
 * (docs/extracts.md, "The EXTRACT_* errors"). 400 with `reason`
 * `EXTRACT_TIMEZONE_REFUSED`; the message and the body's `extract.field`
 * name the field, in model names. Never answered live, and never retried.
 */
export class ExtractTimezoneRefusedError extends BadRequestError {
   override get kind(): "extract_timezone_refused" {
      return "extract_timezone_refused";
   }

   constructor(
      readonly declaredBy: ExtractDeclaredBy,
      /** The stored zone-dependent field the query read, in model names. */
      readonly field: string,
   ) {
      super(
         extractRefusalMessage("EXTRACT_TIMEZONE_REFUSED", declaredBy, field),
      );
   }

   /** The error body's `extract`, with `field`. */
   details(): ExtractUnavailableDetails {
      return { ...detailsOf(this.declaredBy), field: this.field };
   }
}

export class TableOwnershipError extends BadRequestError {
   override get kind(): "table_ownership" {
      return "table_ownership";
   }

   constructor(
      readonly code: string,
      message: string,
   ) {
      super(message);
   }
}

/**
 * A specific argument was malformed; the message says which and what shape was
 * expected. A subclass so MCP advice does not offer Malloy syntax guidance for
 * a non-Malloy argument error. Still a 400.
 */
export class InvalidArgumentError extends BadRequestError {
   override get kind(): "invalid_argument" {
      return "invalid_argument";
   }
}

/**
 * A 400 {@link statementRejection} answers for a statement the database
 * refused over the rows it read: a class, not a module-level set of errors
 * (SD-K-D2). Its message can quote the value a cast refused, and a given's
 * value is a literal in the statement, so the access record keeps
 * {@link STATEMENT_DATA_RECORDED_TEXT} for it, as it keeps a connection
 * error's generic text; the caller is answered the message.
 */
class StatementDataRejection extends InvalidArgumentError {}

/**
 * A dashboard write was refused because the text does not compile; the message
 * names each problem with its line and column. A subclass so telemetry counts
 * a Malloy mistake apart from an API misuse without parsing message text.
 * Still a 400.
 */
export class CompileRefusedError extends BadRequestError {
   override get kind(): CompileRefusedKind {
      return "compile_refused";
   }
}

/**
 * A model path the write path refuses: unsafe as written, the root
 * `index.malloy`, in `public/`, or leading (through a link) outside the
 * package. A subclass so the write metric counts it as `invalid_path` wherever
 * it is raised; still a 400.
 */
export class InvalidModelPathError extends BadRequestError {
   override get kind(): "invalid_model_path" {
      return "invalid_model_path";
   }
}

/**
 * A query request that names neither query text nor a query to run (or a view
 * without its source). A subclass so MCP advice can say how to name a view by
 * its class, not its message. Still a 400.
 */
export class InvalidQueryRequestError extends BadRequestError {
   override get kind(): "invalid_query_request" {
      return "invalid_query_request";
   }
}

/** A document's text carries a URL-producing render tag or markup in a label; counted apart from a restricted construct. */
export class RenderTagRefusedError extends CompileRefusedError {
   override get kind(): "render_tag_refused" {
      return "render_tag_refused";
   }
}

/** The restricted-construct gate could not parse the text, so it judged nothing: a refusal for a fragment, a plain compile problem for one tile of a document. */
export class UnparseableTextError extends CompileRefusedError {
   override get kind(): "unparseable_text" {
      return "unparseable_text";
   }

   constructor(
      message: string,
      /** The parser's own words, which the message alone does not carry. */
      readonly detail: string,
   ) {
      super(message);
   }
}

/**
 * `lookup` carries the environment names that do exist, so an MCP tool can
 * suggest one. They stay out of the message because it is also the REST 404
 * body, and a REST caller may be scoped to one environment by the router.
 */
export class EnvironmentNotFoundError extends Error {
   get kind(): "environment_not_found" {
      return "environment_not_found";
   }

   constructor(
      message: string,
      readonly lookup?: {
         environmentName: string;
         availableEnvironments: string[];
      },
   ) {
      super(message);
   }
}

export class PackageNotFoundError extends Error {
   get kind(): "package_not_found" {
      return "package_not_found";
   }

   constructor(message: string, options?: ErrorOptions) {
      super(message, options);
   }
}

/**
 * A package location (an https, gs:// or s3:// one) that could not be
 * fetched. 424 `PACKAGE_FETCH_FAILED` when it `refused` (nothing is there, or
 * the request or its credential was refused), 502 when it was `unreachable`
 * (a retry may clear it). The message names the class and never the upstream
 * status or errno, which a caller could use to probe what the host answers;
 * the cause carries them to the log.
 */
export class PackageFetchFailedError extends Error {
   get kind(): "package_fetch_failed" {
      return "package_fetch_failed";
   }

   constructor(
      message: string,
      readonly failure: "refused" | "unreachable",
      options?: ErrorOptions,
   ) {
      super(message, options);
      this.name = "PackageFetchFailedError";
   }
}

/**
 * The words a location failure answers with, by class, for a message that
 * names no upstream status or errno.
 */
export function fetchFailureWords(
   failure: "refused" | "unreachable",
   /** The error behind it: this server's own refusals are worded as its own. */
   cause?: unknown,
): string {
   const code = (cause as { code?: unknown } | null | undefined)?.code;
   if (code === "ERR_ADDRESS_FORBIDDEN" || code === "REDIRECT") {
      return "this server will not fetch it: the address or the redirect is one it refuses, so a fresh signature changes nothing";
   }
   return failure === "refused"
      ? "the location did not serve it: nothing is there, or the request or its credential was refused"
      : "the location could not be reached, so it may serve it on a retry";
}

/**
 * An archive this server will not extract: not a zip, corrupt, or holding a
 * symbolic link. 400 `PACKAGE_ARCHIVE_INVALID`; the same archive fails the
 * same way, so it is never retried.
 */
export class PackageArchiveInvalidError extends BadRequestError {
   override get kind(): "package_archive_invalid" {
      return "package_archive_invalid";
   }
}

export class ModelNotFoundError extends Error {
   get kind(): "model_not_found" {
      return "model_not_found";
   }

   constructor(message: string) {
      super(message);
   }
}

/**
 * The refusal of a model nobody may query: no such file, a notebook, or a
 * file off the package's surface. One wording for all of them, so a 404
 * cannot tell a hidden file from a missing one.
 */
export function modelNotQueryableMessage(modelPath: string): string {
   return `No queryable model "${modelPath}".`;
}

/** A {@link ModelNotFoundError} worded as {@link modelNotQueryableMessage}. */
export function modelNotQueryable(modelPath: string): ModelNotFoundError {
   return new ModelNotFoundError(modelNotQueryableMessage(modelPath));
}

/**
 * No report at that path in the package. Distinct from
 * {@link ModelNotFoundError}: a `.malloy` file with no `## artifact` tag is a
 * model, so the file can exist and still not be a report.
 */
export class ReportNotFoundError extends Error {
   get kind(): "report_not_found" {
      return "report_not_found";
   }

   constructor(message: string) {
      super(message);
   }
}

/**
 * No skill with that name is in force for the package, or the skill holds no
 * file at the path asked for.
 */
export class SkillNotFoundError extends Error {
   get kind(): "skill_not_found" {
      return "skill_not_found";
   }

   constructor(message: string) {
      super(message);
   }
}

export type WorkflowNotFoundReason =
   | "WORKFLOW_NOT_SERVED"
   | "WORKFLOW_NOT_DECLARED";

/** No workflow with that name is served for the package. `reason` says whether it was refused or never declared. */
export class WorkflowNotFoundError extends Error {
   get kind(): "workflow_not_found" {
      return "workflow_not_found";
   }

   constructor(
      message: string,
      readonly reason?: WorkflowNotFoundReason,
   ) {
      super(message);
   }
}

export type SkillSetNotFoundReason =
   | "SKILL_SET_NOT_SERVED"
   | "SKILL_SET_NOT_DECLARED";

/** No skill set with that name, or no file of it, is served for the package. `reason` says whether a missing set was refused or never declared, and is absent for a missing file. */
export class SkillSetNotFoundError extends Error {
   get kind(): "skill_set_not_found" {
      return "skill_set_not_found";
   }

   constructor(
      message: string,
      readonly reason?: SkillSetNotFoundReason,
   ) {
      super(message);
   }
}

/** A request that names more than one thing where it must name one. 409. */
export class ConflictError extends Error {
   get kind(): "conflict" {
      return "conflict";
   }

   constructor(message: string) {
      super(message);
      this.name = "ConflictError";
   }
}

export class ConnectionNotFoundError extends Error {
   get kind(): "connection_not_found" {
      return "connection_not_found";
   }

   constructor(message: string) {
      super(message);
   }
}

/**
 * The connection is reachable and authenticated but holds no table at that
 * path: the caller's bad reference, so 404. Distinct from
 * {@link ConnectionError} (502 unless its row says otherwise) because a 5xx
 * counts against the router's error budget and pages on-call for a typo in
 * someone's model.
 */
export class TableNotFoundError extends Error {
   get kind(): "table_not_found" {
      return "table_not_found";
   }

   constructor(message: string) {
      super(message);
   }
}

export class ConnectionError extends Error {
   get kind(): ConnectionKind {
      return "connection";
   }

   /**
    * True when {@link message} was authored by this server and is safe to
    * return; false when it carries a driver message verbatim, which can name
    * an internal host or echo SQL. Only the throw site knows which, so it
    * decides. Defaults to false so an unmarked throw site leaks nothing.
    */
   readonly callerSafe: boolean;

   constructor(message: string, options?: { callerSafe?: boolean }) {
      super(message);
      this.callerSafe = options?.callerSafe ?? false;
   }
}

/**
 * The database could not be reached (refused, reset, timed out or closed), so
 * the query never ran: 502 with `reason: CONNECTION_FAILED`. Not 503, which
 * makes a router rerun the query elsewhere against the same database. Raised
 * where {@link isConnectionFailure} matched; the driver message is logged and
 * generalized because it can name an internal host and port.
 */
export class ConnectionFailedError extends ConnectionError {
   override get kind(): "connection_failed" {
      return "connection_failed";
   }
}

/**
 * A caller's own login to its database did not finish within the caller's
 * wait (`sessions.waitMs`, or a load's, publish's or bind's own deadline):
 * the database is slow or unreachable, not short of
 * sessions, so it is answered as the database being unreachable
 * (`CONNECTION_FAILED`), with this server-authored message, rather than as
 * `CONNECTION_POOL_EXHAUSTED`. The login carries on; its session goes to the
 * pool if it succeeds.
 */
export class SessionLoginTimeoutError extends ConnectionError {
   override get kind(): "session_login_timeout" {
      return "session_login_timeout";
   }

   /** `limit` names the wait that ran out. */
   constructor(
      connectionName: string,
      waitMs: number,
      limit = "sessions.waitMs",
   ) {
      super(
         `Connection '${connectionName}' did not finish logging in to its database within ${waitMs / 1000} s (${limit})`,
         { callerSafe: true },
      );
      this.name = "SessionLoginTimeoutError";
   }
}

/**
 * The database reported more rows than it returned, and no row limit cut
 * them: BigQuery returns one results page of about 10 MB, and the connector
 * reads only that page (malloydata/malloy#3243). A short answer is a wrong
 * answer, so it is refused rather than served: 502 with
 * `reason: RESULT_TRUNCATED`. Retrying returns the same page, so the caller
 * shrinks the answer instead.
 */
export class ResultTruncatedError extends ConnectionError {
   override get kind(): "result_truncated" {
      return "result_truncated";
   }

   constructor(returned: number, reported: number) {
      super(
         `The database returned ${returned} of the ${reported} rows it reported, and no row limit cut them: BigQuery returns one results page of about 10 MB, and the rest of the answer was not read. The query was refused rather than answered short. Project fewer columns or return fewer rows so the answer fits in one page.`,
         { callerSafe: true },
      );
      this.name = "ResultTruncatedError";
   }
}

/**
 * A model names a connection the environment does not have, usually one
 * deleted after the package loaded: 424 with `reason: CONNECTION_NOT_FOUND`.
 * Distinct from {@link ConnectionNotFoundError}, the 404 for a name the caller
 * typed into a connection route.
 */
export class UnconfiguredConnectionError extends Error {
   get kind(): "unconfigured_connection" {
      return "unconfigured_connection";
   }

   /**
    * The message without the list of configured connections: what a query
    * caller is told (the 424 `CONNECTION_NOT_FOUND`), since a caller behind a
    * gateway need not learn every connection in the environment. The full
    * message, with the list, is what an author reads at the model line.
    */
   readonly callerMessage: string;

   /**
    * `known`, when given, is the names the environment does have. `told`, when given,
    * is the whole message, with the model line, as a compile said it.
    */
   constructor(
      name: string,
      options?: { cause?: unknown; known?: string[]; told?: string },
   ) {
      const known = options?.known;
      const callerMessage = `No connection named "${name}" found in config`;
      super(
         options?.told ??
            callerMessage +
               (known === undefined
                  ? ""
                  : known.length === 0
                    ? `; none is configured here besides each package's own "duckdb"`
                    : `; the connections configured here are ${known.map((k) => `"${k}"`).join(", ")}, and each package's own "duckdb"`),
         options,
      );
      this.callerMessage = callerMessage;
   }
}

/**
 * Every database session a connection may open from this process was busy for
 * the whole wait, so the query never reached the database: this connection's
 * capacity on this server, not the database's failure, so a 503
 * `CONNECTION_POOL_EXHAUSTED` to retry later or elsewhere, with a
 * server-authored message naming the connection, so the caller learns the
 * cause instead of the generic upstream text.
 */
export class ConnectionPoolExhaustedError extends ConnectionError {
   override get kind(): "connection_pool_exhausted" {
      return "connection_pool_exhausted";
   }

   /** The session broker's account of the wait, the body's `pool`. */
   readonly pool?: SessionPoolExhaustion;

   /** Seconds a caller should wait before retrying, sent as Retry-After. */
   readonly retryAfterSeconds: number = 5;

   constructor(
      message: string,
      pool?: SessionPoolExhaustion,
      retryAfterSeconds?: number,
   ) {
      super(message, { callerSafe: true });
      this.name = "ConnectionPoolExhaustedError";
      if (pool) this.pool = pool;
      if (retryAfterSeconds !== undefined) {
         this.retryAfterSeconds = retryAfterSeconds;
      }
   }

   /** The session broker's refusal, worded from its account of the wait. */
   static forSessions(
      pool: SessionPoolExhaustion,
      retryAfterSeconds?: number,
   ): ConnectionPoolExhaustedError {
      return new ConnectionPoolExhaustedError(
         noFreeDatabaseSessionMessage(pool),
         pool,
         retryAfterSeconds,
      );
   }
}

/**
 * The session broker's refusal anywhere in `error`'s cause chain, or
 * undefined: a caller that reports failures as data (a connection test)
 * passes it on, so it answers as every other route does.
 */
export function sessionBrokerRefusal(
   error: unknown,
): ConnectionPoolExhaustedError | undefined {
   const seen = new Set<unknown>();
   for (
      let current: unknown = error;
      current instanceof Error && !seen.has(current);
      current = (current as { cause?: unknown }).cause
   ) {
      seen.add(current);
      if (current instanceof ConnectionPoolExhaustedError) return current;
   }
   return undefined;
}

/**
 * Why the session broker had no session for a statement
 * (docs/database-sessions.md §5): the connection and pool it asked for
 * (`catalogConnection` for a catalog read, on the connection's catalog
 * connection), that pool's size in force (`cap`), the sessions in use and the
 * statements waiting in it, how long it waited, and what it was waiting on
 * (`cause`): `queue_full`, `cap` (the pool full), `breaker` (the pools
 * lowered after a refused login), `login_rate` or `total` (the server-wide
 * cap).
 */
export interface SessionPoolExhaustion {
   connection: string;
   /** The pool the statement asked: `query` or `build`; a catalog read's is `query`. */
   class: "query" | "build";
   /** Present, true, for a catalog read: refused by the connection's catalog connection. */
   catalogConnection?: true;
   cap: number;
   inUse: number;
   waiting: number;
   waitedMs: number;
   cause: "queue_full" | "cap" | "breaker" | "login_rate" | "total";
}

/**
 * Why a query did not fit, the `QUERY_RESOURCES_EXHAUSTED` body's `cause`, a
 * stable set. `memory`: DuckDB's own out-of-memory error, so the memory
 * available to the query ran out (the instance's limit, shared by its
 * queries), or a spill outgrew the space it may use, which DuckDB reports in
 * the same words. `spill_refused`: the query needed to spill, and this
 * package sandbox may not (the worker log's `spillRefused`).
 */
export type QueryResourcesExhaustedCause = "memory" | "spill_refused";

/**
 * DuckDB could not finish a query within the memory it may use: it ran out of
 * memory, or it needed to spill to disk and could not. The query is not
 * malformed, so this is not the caller's 400: 503 with
 * `reason: QUERY_RESOURCES_EXHAUSTED`. A package sandbox cannot spill at all
 * today: Malloy's `sandboxed` policy forces `temp_file_encryption`, and the
 * sandbox's frozen extensions cannot load the crypto module that writes an
 * encrypted temp file, so any query or build that must spill fails here. The
 * message is this server's own; DuckDB's text can quote a value and is logged.
 */
export class QueryResourcesExhaustedError extends ConnectionError {
   override get kind(): "query_resources_exhausted" {
      return "query_resources_exhausted";
   }

   /**
    * Why the query did not fit, the body's `cause`. The property is named
    * `exhaustion` because `cause` on an Error is the standard `Error.cause`,
    * the driver error this one wraps.
    */
   readonly exhaustion: QueryResourcesExhaustedCause;

   constructor(
      message: string,
      options: { exhaustion: QueryResourcesExhaustedCause; cause?: unknown },
   ) {
      super(message, { callerSafe: true });
      this.name = "QueryResourcesExhaustedError";
      this.exhaustion = options.exhaustion;
      if (options.cause !== undefined) {
         (this as { cause?: unknown }).cause = options.cause;
      }
   }
}

/** The fixed words of {@link DuckDBInstanceUnrecoverableError}, which {@link duckDBRefusalOfMessage} reads back from text. */
const DUCKDB_UNRECOVERABLE_MESSAGE =
   "This connection's DuckDB instance was invalidated by an internal " +
   "error and cannot be recovered without a server restart.";

/** The fixed words of the refusal held only while a call still on a dead instance has not ended, which that call's end clears; read back like {@link DUCKDB_UNRECOVERABLE_MESSAGE}. */
export const DUCKDB_DRAIN_OVERDUE_MESSAGE =
   "This connection's DuckDB instance was invalidated by an internal " +
   "error and a call on it has not ended, so it is refused while that call runs; it is freed when the call ends and the instance closes, or by a server restart.";

/**
 * The fixed words of the refusal of an open of a path whose deleted
 * connection's database could not be moved aside, after repeated attempts:
 * opening the path would serve the deleted database. Read back like
 * {@link DUCKDB_UNRECOVERABLE_MESSAGE}.
 */
export const DUCKDB_DELETED_FILE_UNMOVED_MESSAGE =
   "This connection's DuckDB file still holds the database of a deleted " +
   "connection of the same name, which could not be moved aside, so it is " +
   "not opened. Remove the file (and its .wal) by hand, or restart the " +
   "server, which moves it at startup.";

/** The fixed words of {@link StoreUnrecoverableError}, which {@link duckDBRefusalOfMessage} reads back from text. */
const STORE_UNRECOVERABLE_MESSAGE =
   "This server's own database could not be reopened after an internal error, so its liveness probe now fails. A supervised server restarts on its own; retry in a minute.";

/** The fixed words of {@link DuckDBInstanceReplacingError}. */
const DUCKDB_REPLACING_MESSAGE =
   "This connection's DuckDB instance is temporarily unavailable: it " +
   "is being replaced after an internal error. Retry shortly.";

/**
 * A connection's DuckDB instance was invalidated by an internal error and
 * cannot be closed safely (a connection on it failed to disconnect, its own
 * close failed, or a call on it never ends), so only a
 * restart reopens it. A 503 though a connection error: the fault is this pod's
 * own, so a router reruns the query on another replica.
 */
export class DuckDBInstanceUnrecoverableError extends ConnectionError {
   override get kind():
      | "duckdb_instance_unrecoverable"
      | "store_unrecoverable" {
      return "duckdb_instance_unrecoverable";
   }

   constructor(message: string = DUCKDB_UNRECOVERABLE_MESSAGE) {
      super(message, { callerSafe: true });
      this.name = "DuckDBInstanceUnrecoverableError";
   }
}

/**
 * A connection's own setup (an `attachedDatabases` ATTACH, its `setupSQL`, a
 * DuckLake attach, a package sandbox's session setup) crashed its DuckDB
 * instance with an INTERNAL or FATAL error. A 424 like rejected credentials:
 * the fault is usually the connection's configuration, so a retry fails the
 * same way (the latch answers it). The latch is process memory: an edit of
 * that connection's config or a restart clears it, and a package sandbox's
 * lasts for its package load, so a reload tries again. A restart reruns the
 * same setup, so it helps only when the cause was outside the configuration
 * (a file the setup reads, say). It names the connection and the error class
 * only, as {@link DuckDBQueryCrashedError} does, since DuckDB's text can quote
 * a value.
 */
export class ConnectionSetupCrashedError extends ConnectionError {
   override get kind(): "connection_setup_crashed" {
      return "connection_setup_crashed";
   }

   constructor(
      readonly fatalType: "INTERNAL" | "FATAL",
      connection: string,
   ) {
      super(
         `The setup of connection "${connection}" crashed its database engine (a DuckDB ${fatalType} error), so every request that needs it fails. Fix the connection's configuration (for a package's own sandbox, reload the package). A retry fails the same way, and a restart reruns the same setup, so a restart helps only when the cause was outside the configuration, such as a file the setup reads.`,
         { callerSafe: true },
      );
      this.name = "ConnectionSetupCrashedError";
   }
}

/**
 * The publisher.db store's instance could not be reopened after a fatal error:
 * the whole process is down, and `/health/liveness` fails. A subclass so
 * the store's refusal still reads as a DuckDB refusal wherever a load or a
 * reload asks.
 */
export class StoreUnrecoverableError extends DuckDBInstanceUnrecoverableError {
   override get kind(): "store_unrecoverable" {
      return "store_unrecoverable";
   }

   readonly retryAfterSeconds = 30;

   constructor() {
      super(STORE_UNRECOVERABLE_MESSAGE);
      this.name = "StoreUnrecoverableError";
   }
}

/**
 * The phrase every {@link ConnectionPoolExhaustedError} message carries, which
 * a schema read reports only as text: {@link databaseBusyMarker} matches it.
 */
const NO_FREE_DATABASE_SESSION = "has no free database session";

/** The message a {@link ConnectionPoolExhaustedError} for `pool.connection` carries. */
export function noFreeDatabaseSessionMessage(
   pool: SessionPoolExhaustion,
): string {
   const head = pool.catalogConnection
      ? `Connection '${pool.connection}' ${NO_FREE_DATABASE_SESSION} for a catalog read on its catalog connection`
      : `Connection '${pool.connection}' ${NO_FREE_DATABASE_SESSION} for its ${pool.class} pool`;
   const why =
      pool.cause === "queue_full"
         ? `${pool.waiting} statements were already waiting for one`
         : pool.cause === "breaker" && pool.waitedMs === 0
           ? "the database refused this server's last login for lack of connections, so no other is tried until its cool-down ends"
           : `none came free within ${pool.waitedMs / 1000} s`;
   if (pool.cause === "login_rate") {
      // A login token, not a pool slot, ran out: the pool may have room.
      return `${head}: no login to the database was left in the connection's login rate (sessions.loginsPerSecond, sessions.loginBurst). Retry after the Retry-After, once a login token is free.`;
   }
   if (pool.cause === "breaker") {
      return `${head}: ${why}. Retry after the Retry-After.`;
   }
   if (pool.cause === "total") {
      // Other databases hold this server's sessions: fewer statements on
      // this one would not help.
      return `${head}: this server's sessions across every database (sessions.total, PUBLISHER_SESSIONS_TOTAL) are all in use, and ${why}. Retry once other databases' work finishes, or ask the operator to raise PUBLISHER_SESSIONS_TOTAL.`;
   }
   return `${head}: this server holds at most ${pool.cap} in that pool of the connection, and ${why}. Retry once fewer statements are running on that connection.`;
}

/**
 * The database answered, but a row does not fit the schema Malloy declared for
 * the result, so the result could not be built (Malloy's wrapper threw on a
 * value of the wrong type). A 502 like any other database-side failure: the
 * query and the model are not the caller's to fix, and the server is not
 * failing on its own. The message is server-authored; the wrapper's own text
 * (a JavaScript TypeError) is logged where this is raised.
 */
export class ResultShapeError extends ConnectionError {
   override get kind(): "result_shape" {
      return "result_shape";
   }

   constructor(options?: { cause?: unknown }) {
      super(
         "The database returned a row that does not fit the result's schema, " +
            "so the result could not be built.",
         { callerSafe: true },
      );
      if (options?.cause !== undefined) this.cause = options.cause;
      this.name = "ResultShapeError";
   }
}

/**
 * A build or serve path named a storage destination the environment does not
 * configure. 422 rather than 404 because the destination is not the resource
 * being addressed; see {@link StorageDestinationNotFoundError} for that case.
 */
export class DestinationNotFoundError extends Error {
   get kind(): "destination_not_found" {
      return "destination_not_found";
   }

   constructor(message: string) {
      super(message);
   }
}

/**
 * A database build's table is placed, by its `name=`, in a container (a
 * BigQuery dataset, a schema) its warehouse does not hold, or holds in
 * another location than the connection declares. No build creates one, so
 * the build stops before it writes anything: deterministic, 422. The plan
 * refuses such a table as `container_not_found`; this is the build's own
 * check, for a plan whose read failed or a container dropped since.
 */
export class ContainerNotFoundError extends Error {
   get kind(): "container_not_found" {
      return "container_not_found";
   }

   constructor(message: string) {
      super(message);
      this.name = "ContainerNotFoundError";
   }
}

/** The storage destination a request's path addresses is not configured: 404. */
export class StorageDestinationNotFoundError extends Error {
   get kind(): "storage_destination_not_found" {
      return "storage_destination_not_found";
   }

   constructor(message: string) {
      super(message);
   }
}

/**
 * A DuckLake destination's catalog has never been created (nothing built into
 * it yet): 404. The message is composed here, never copied from DuckDB's,
 * which names the metadata connection string.
 */
export class StorageCatalogNotFoundError extends Error {
   get kind(): "storage_catalog_not_found" {
      return "storage_catalog_not_found";
   }

   constructor(message: string) {
      super(message);
   }
}

/**
 * The database rejected the connection's credentials. 424 with
 * `reason: CONNECTION_AUTH_FAILED`: the fix is the connection's configuration,
 * not the query and not a retry.
 */
export class ConnectionAuthError extends Error {
   get kind(): "connection_auth" | "connection_secret_unreadable" {
      return "connection_auth";
   }

   constructor(message: string) {
      super(message);
   }
}

/**
 * A connection (or storage destination) whose stored secret this server
 * cannot decrypt: no key set, the wrong key, or a value sealed for another
 * row or field. Only that connection fails; its packages report it in
 * `loadErrors`. 424 with `reason: CONNECTION_SECRET_UNREADABLE`, since the
 * fix is configuration. A ConnectionAuthError, so every path that reads a
 * rejected login as configuration reads this one so too. The message names
 * the connection, the field and the setting, never the value.
 */
export class ConnectionSecretUnreadableError extends ConnectionAuthError {
   override get kind(): "connection_secret_unreadable" {
      return "connection_secret_unreadable";
   }

   constructor(connectionName: string, field: string) {
      super(
         `Connection "${connectionName}": its stored secret (${field}) could not be decrypted with store.secretsKey (PUBLISHER_STORE_SECRETS_KEY) or store.secretsKeyPrevious (PUBLISHER_STORE_SECRETS_KEY_PREVIOUS). Set the key it was encrypted with, or write the connection's secret again.`,
      );
      this.name = "ConnectionSecretUnreadableError";
   }
}

/**
 * The object store behind a table (a DuckLake data path, a bucket a file is
 * read from) refused the database's read of its files: 403. Under an
 * environment-configured data path ({@link managed}), `reason:
 * STORAGE_ACCESS_DENIED`: the query and the model are fine, the storage
 * credentials the database reads with are not. At a path the query or the
 * model names itself, `reason: PATH_ACCESS_DENIED`: the path, or the
 * caller's grant to it, is what to fix. The driver's text quotes the
 * object's URL (bucket, organization and database paths), so it is this
 * error's message, which is logged, and the answer names only `subject`, the
 * source or connection the caller asked for.
 */
export class StorageAccessDeniedError extends Error {
   get kind(): "storage_access_denied" {
      return "storage_access_denied";
   }

   /**
    * The refused URL lies under a storage destination's or a DuckLake
    * catalog's configured data path, so the fault is the database's storage
    * credentials, not the query. Set by the layer that holds the environment
    * (`Environment.isConfiguredStorageUrl`); unset, the answer does not claim
    * the query is fine: the URL may be one the query names itself.
    */
   managed = false;

   constructor(
      message: string,
      /** What the caller read, in its own terms: a source or a connection. */
      readonly subject?: string,
      /** The refused URL, for {@link managed}; never sent. */
      readonly url?: string,
      /** Whether {@link subject} names a source (the query route) or a connection (`sqlQuery`). */
      readonly subjectKind: "source" | "connection" = "source",
   ) {
      super(message);
   }

   /** The answer's message: no URL, no driver text. */
   get callerMessage(): string {
      const reads =
         this.subject === undefined
            ? "the query reads"
            : this.subjectKind === "connection"
              ? `this query reads through connection "${this.subject}"`
              : `source "${this.subject}" reads`;
      return this.managed
         ? `The storage holding the data ${reads} refused the database's read (HTTP 403). The query and the model are fine; the database's storage credentials are not.`
         : `The storage at a path ${reads} refused access (HTTP 403).`;
   }

   /** What an agent should do next, by {@link managed}. */
   get suggestions(): string[] {
      return this.managed
         ? [
              "The query and the model are fine. Do not rewrite them, and do not retry: it fails the same way until the storage credentials are fixed.",
              "Report that the database's credentials for the storage holding this table's data were refused.",
           ]
         : [
              "Check the path the query or the model reads (a file or table URL) and that the database may read it. Retrying unchanged fails the same way.",
           ];
   }
}

/**
 * A query answered from a stored table or an extract whose data file is
 * gone from its database's storage (deleted under it, on disk or in an
 * object store). 409, as an extract that is not built: the table's state
 * refuses the query, a retry anywhere fails the same way, and a rebuild
 * fixes it. The message names only `subject`; the driver's text, which
 * quotes the file's path, is kept on `cause` and never logged or sent.
 */
export class StoredDataMissingError extends Error {
   get kind(): "stored_data_missing" {
      return "stored_data_missing";
   }

   constructor(
      /** The source the caller read. */
      readonly subject?: string,
      options?: ErrorOptions,
   ) {
      const reads =
         subject === undefined
            ? "the query reads"
            : `source "${subject}" reads`;
      super(
         `A data file of the stored table ${reads} is missing from its database's storage, so it cannot answer until the table is rebuilt. The query and the model are fine.`,
         options,
      );
      this.name = "StoredDataMissingError";
   }
}

/**
 * `error` as a {@link StorageAccessDeniedError} when it is an object store
 * refusing a read ({@link isObjectStoreRefusal}), naming `subject`; undefined
 * otherwise. One classifier for the query route and the raw `sqlQuery`
 * route.
 */
export function storageAccessFailure(
   error: unknown,
   subject?: string,
   subjectKind: "source" | "connection" = "source",
): StorageAccessDeniedError | undefined {
   if (error instanceof StorageAccessDeniedError) return error;
   const url = objectStoreRefusalUrl(error);
   if (url === undefined) return undefined;
   const message = error instanceof Error ? error.message : String(error);
   return new StorageAccessDeniedError(message, subject, url, subjectKind);
}

// A reachable catalog whose on-disk format the pinned DuckLake extension cannot
// attach (see ducklake_version.ts). 422, so it does not read as a credentials
// problem.
export class UnsupportedCatalogFormatError extends Error {
   get kind(): "unsupported_catalog_format" {
      return "unsupported_catalog_format";
   }

   constructor(message: string) {
      super(message);
   }
}

/**
 * DuckLake's refusal to write something its catalog's format does not hold (a
 * type 1.1 added, into a 1.0 catalog), as a 422 in Publisher's words, or
 * undefined for any other error. DuckLake's own advice is to migrate the
 * catalog at the attach, which Publisher never does: a server on an older
 * DuckDB could no longer open it. Read of every failed build's message, which
 * can quote a file's content at any length: the middle is bounded, so the
 * match takes time in proportion to it.
 */
export function catalogFormatRefusal(
   error: unknown,
): UnsupportedCatalogFormatError | undefined {
   const said =
      /DuckLake (\d+\.\d+) does not support (.{1,1000}?) - attach with AUTOMATIC_MIGRATION/s.exec(
         error instanceof Error ? error.message : String(error),
      );
   if (!said) return undefined;
   const [, format, what] = said;
   const type = /^the (.+) type$/.exec(what)?.[1];
   return new UnsupportedCatalogFormatError(
      `The DuckLake catalog is format ${format}, which does not support ${what}, so nothing was written. ` +
         (type ? `Cast the ${type} column to a type the catalog holds. ` : "") +
         "An existing catalog keeps its format: `ducklake.newCatalogFormat` sets that of a new one only.",
   );
}

export class ModelCompilationError extends Error {
   get kind(): "model_compilation" {
      return "model_compilation";
   }

   /**
    * The compiler's diagnostics, when the error it wraps has them: they say
    * which failures were of a read and which of the model's text.
    */
   declare readonly problems?: readonly { code?: string; message?: string }[];

   // Any message-bearing object, so callers can add context and keep the 424.
   constructor(
      error: { message: string },
      /** What the model reads could not be read: nothing is known to be wrong with its own text. */
      readonly isInputUnread = false,
   ) {
      super(error.message);
      const { problems } = error as { problems?: unknown };
      if (Array.isArray(problems)) {
         // Not enumerable: a log line or a body never prints them.
         Object.defineProperty(this, "problems", { value: problems });
      }
   }
}

/**
 * A published version's files are missing and could not be fetched again
 * from where it was published (unreachable, or changed since). 424: the
 * dependency the version needs is what failed, not the request.
 */
export class VersionFilesMissingError extends Error {
   get kind(): "version_files_missing" {
      return "version_files_missing";
   }

   /**
    * `retryable`: the files could not be fetched again from where the
    * version was published (or a recent fetch failed and is backed off), so
    * a later request may restore them; false when the location no longer
    * holds what was published.
    */
   constructor(
      message: string,
      readonly retryable = false,
   ) {
      super(message);
      this.name = "VersionFilesMissingError";
   }
}

/**
 * The package's publisher.json cannot be used as written, so the package is not
 * served. 424, like a model that does not compile; 400 for a materialization
 * mistake (`materialization.freshness`), as the same mistake on an annotation
 * answers. The worker flags it `isManifestError`, with its status, so the
 * pool restores the class instead of reporting the author's typo as a 503
 * outage.
 */
export class PackageManifestError extends Error {
   get kind(): "package_manifest" {
      return "package_manifest";
   }

   constructor(
      message: string,
      readonly status: 400 | 424 = 424,
      /**
       * `text`: what publisher.json says. Trying again does not cure it: a new
       * version does, or for a setting that needs an LLM, a server with one.
       * `file`: the state of it or of a file it names on this disk, which may pass.
       */
      readonly about: "text" | "file" = "text",
   ) {
      super(message);
      this.name = "PackageManifestError";
   }
}

/**
 * A persist source cannot materialize into a `storage=` destination: an
 * unbound free parameter, a given reference (an RLAC/tenant-isolation
 * refusal), or a shape that does not compile in DuckDB. 422, a hard refusal,
 * never a silent fallback; a distinct class so the givens refusal is greppable
 * for security review. `reason` is what a build plan counts a refused source
 * under (`recordEligibilityRefused`).
 */
export class MaterializationEligibilityError extends Error {
   get kind(): "materialization_eligibility" {
      return "materialization_eligibility";
   }

   readonly reason?: EligibilityRefusalReason;

   /**
    * When a run refused every source it was asked to build: each source's
    * own refusal, by sourceEntityId, which the FAILED run records on its
    * manifest (`failedRunManifestOf`, materialization/run).
    */
   runFailures?: Record<string, object>;

   /**
    * The refused sources `runFailures` does not report, by sourceID, which
    * the FAILED run records as `metadata.refusedSources`.
    */
   runRefused?: Record<string, object>;

   /** The files that the run went without, for its `metadata`. */
   runOmitted?: object;

   constructor(error: { message: string; reason?: EligibilityRefusalReason }) {
      super(error.message);
      this.name = "MaterializationEligibilityError";
      this.reason = error.reason;
   }
}

/**
 * A chained `storage=` build depends on a persisted upstream it has no table
 * for (not built this run, not supplied, or in another destination).
 * Recomputing it from raw would rebuild a stored table nobody asked for, so
 * the build fails: every build is strict, and none falls back.
 */
export class ChainedUpstreamMissingError extends Error {
   get kind(): "chained_upstream_missing" {
      return "chained_upstream_missing";
   }

   readonly missing: readonly string[];
   /**
    * Why each missing upstream could not be used, by name, when the thrower
    * knows: lets a caller act on one cause (an entry at the wrong tier)
    * without parsing the joined message.
    */
   readonly details?: readonly { name: string; detail: string }[];

   constructor(
      missing: readonly string[],
      detail: string,
      details?: readonly { name: string; detail: string }[],
   ) {
      super(detail);
      this.name = "ChainedUpstreamMissingError";
      this.missing = missing;
      if (details) this.details = details;
   }
}

/**
 * A chained `storage=` build had every stored upstream, but the model assembled
 * over them did not compile: a limit of what the build can carry, not of the
 * source. Recomputing from raw would rebuild the handed-in tables, so it
 * fails like a missing upstream: every build is strict.
 */
export class ChainedShapeNotCarriedError extends Error {
   get kind(): "chained_shape_not_carried" {
      return "chained_shape_not_carried";
   }

   constructor(detail: string) {
      super(detail);
      this.name = "ChainedShapeNotCarriedError";
   }
}

/**
 * A run's host fence (`buildInstructions.fence`) is older than one
 * already recorded: a newer owner of the package has written, so this
 * runner must not. At create, 422 with `reason: FENCE_STALE`, a permanent
 * refusal (never 409, which a host retries): retrying the same epoch fails
 * the same way. During the run, a source's failure with `code: fence_stale`,
 * nothing written, not retryable: also, with no fence sent, an instruction
 * whose generation is older than the build its table holds.
 */
export class FenceStaleError extends Error {
   get kind(): "fence_stale" {
      return "fence_stale";
   }

   /** The SourceFailure `code`. */
   readonly code = "fence_stale";

   constructor(
      message: string,
      /** The run's epoch, when it sent one. */
      readonly fence?: number,
      /** The newer epoch recorded, when it was read. */
      readonly currentFence?: number,
   ) {
      super(message);
      this.name = "FenceStaleError";
   }
}

/**
 * A re-sent build refused because a swap another runner cut short left the
 * previous table beside the table at its name, and this run could not put
 * it back, nor tell whether the table there is a committed build: building
 * would replace the last good copy with nothing committed in its place.
 * Retryable: the cut runner's repair, or a later re-send, settles it.
 */
export class CutSwapUnsettledError extends Error {
   get kind(): "cut_swap_unsettled" {
      return "cut_swap_unsettled";
   }

   /** The SourceFailure `code`. */
   readonly code = "cut_swap_unsettled";

   constructor(table: string, why: string) {
      super(
         `The table ${table} is not built: a swap another runner cut short ` +
            `left its previous build beside it, and ${why}. No build ` +
            `started, but the settle may have moved tables at that name: the ` +
            `run's targets say what it owes. A retry settles it once the ` +
            `other runner's repair, or this one, has.`,
      );
      this.name = "CutSwapUnsettledError";
   }
}

/**
 * A build wrote its table but could not read back the table's column
 * contract (`ManifestEntry.contract`), which a table must carry to be served
 * from. The source fails with SourceFailure code `contract_capture_failed`
 * (non-terminal: a retry reads it again), and its previous table, if any, is
 * left as it was: the read runs before the write is swapped in or committed
 * wherever the build has a staging table or a transaction.
 */
export class ContractCaptureFailedError extends Error {
   get kind(): "contract_capture_failed" {
      return "contract_capture_failed";
   }

   /** The SourceFailure `code`. */
   readonly code = "contract_capture_failed";

   constructor(table: string, read: string) {
      super(
         `The column contract of the table ${table} could not be read back ` +
            `(${read}), so the build is not recorded: a table with no ` +
            `contract is never served from. The previous table, if any, is ` +
            `left as it was; a retry reads it again.`,
      );
      this.name = "ContractCaptureFailedError";
   }
}

/**
 * A build's upstream table is not what the plan it was planned from recorded
 * for it (its stored columns read otherwise than the plan's proof assumed):
 * the plan is stale, or the upstream incompatible. The source fails with
 * SourceFailure code `schema_incompatible` (non-terminal), and the package
 * reads its tables and derives its plan again, which then proves the build
 * against the upstream's recorded columns or refuses it at plan.
 */
export class SchemaIncompatibleError extends Error {
   get kind(): "schema_incompatible" {
      return "schema_incompatible";
   }

   /** The SourceFailure `code`. */
   readonly code = "schema_incompatible";

   constructor(
      message: string,
      /** The tables found otherwise, by content address, for the drift handler. */
      readonly handles: readonly string[] = [],
   ) {
      super(message);
      this.name = "SchemaIncompatibleError";
   }
}

/**
 * An instructed source whose definition no longer compiles to the address
 * the instruction was dispatched for: what it reads changed at its origin
 * (an upstream table gained or lost a column) since the plan the host read.
 * Nothing is built, and the failure is reported under the dispatched
 * address, never the new one: SourceFailure code `definition_changed`,
 * `retryable: false` until the host reads the plan again and dispatches
 * the new address.
 */
export class DefinitionChangedError extends Error {
   get kind(): "definition_changed" {
      return "definition_changed";
   }

   /** The SourceFailure `code`. */
   readonly code = "definition_changed";

   constructor(
      readonly sourceName: string,
      readonly dispatched: string,
      readonly compiled: string,
   ) {
      super(
         `'${sourceName}' is not built: its definition changed underneath it at its origin (what it reads changed since the plan was read), so it no longer compiles to the address ${dispatched} it was dispatched for (it compiles to ${compiled} now). Read the build plan again and build the address it names`,
      );
      this.name = "DefinitionChangedError";
   }
}

/**
 * A chained build reads a stored upstream whose manifest entry does not prove
 * it was built on the connection of the source being compiled: the entry
 * names no `connectionName` while another configured connection may share
 * that connection's digest (one fingerprint, two BigQuery connections on one
 * project, ...), so its content address does not say which connection built
 * it; or it names another connection. The source fails with SourceFailure
 * code `upstream_connection_unproven`, `retryable: false`: the same manifest
 * and references fail the same way until the host sets `connectionName` on
 * every entry and reference, or gives the connections distinct fingerprints.
 * `unproven` names the upstreams, by content address.
 */
export class UpstreamConnectionUnprovenError extends Error {
   get kind(): "upstream_connection_unproven" {
      return "upstream_connection_unproven";
   }

   /** The SourceFailure `code`. */
   readonly code = "upstream_connection_unproven";

   constructor(
      sourceName: string,
      upstreams: readonly { name: string; detail: string }[],
      /** The upstreams' content addresses (`sourceEntityId`). */
      readonly unproven: readonly string[],
      /**
       * Every upstream is unproven only because a connection's digest could
       * not be read (a timeout, an unreachable proxy): a read later may prove
       * it, so a retry may build.
       */
      readonly retryable = false,
   ) {
      super(
         `Failed to materialize source '${sourceName}': ` +
            upstreams.map((u) => u.detail).join("; ") +
            `. A build never reads a stored upstream it cannot prove was built ` +
            `on its own connection; set connectionName on every manifest entry ` +
            `and build reference.`,
      );
      this.name = "UpstreamConnectionUnprovenError";
   }
}

/**
 * The config file exists but cannot be read (malformed JSON, a rejected shape,
 * an unset `${VAR}`). Unlike an absent file, which falls back to the bundled
 * default, this must not degrade to serving nothing while reporting healthy.
 *
 * A `retrieval` block that a variable or flag makes invalid is reported the
 * same way, but names those as the fix: moving the file aside leaves them set.
 */
export class PublisherConfigError extends Error {
   get kind(): "publisher_config" {
      return "publisher_config";
   }

   constructor(configName: string, cause: unknown) {
      const reason = (
         cause instanceof Error ? cause.message : String(cause)
      ).replace(/\.+$/, "");
      const outside =
         cause instanceof RetrievalSettingsError ? cause.outside : [];
      super(
         outside.length > 0
            ? `The retrieval settings are invalid: ${reason}. Fix ${outside.join(
                 " or ",
              )}, or the file; moving the file aside leaves ${
                 outside.length === 1 ? "it" : "them"
              } set.`
            : `Could not read ${configName}: ${reason}. Fix the file, or move it aside to fall back to the bundled default.`,
      );
      this.name = "PublisherConfigError";
      this.cause = cause;
   }
}

/**
 * The server is deployed in a way it cannot work with, such as a credentials
 * path that names a directory. HTTP 500 with the message, which this server
 * composes and which tells the operator what to change.
 */
export class ServerConfigurationError extends Error {
   get kind(): "server_configuration" {
      return "server_configuration";
   }

   constructor(message: string) {
      super(message);
      this.name = "ServerConfigurationError";
   }
}

export class FrozenConfigError extends Error {
   get kind(): "frozen_config" {
      return "frozen_config";
   }

   constructor(
      message = `Publisher config can't be updated when ${PUBLISHER_CONFIG_NAME} has { "frozenConfig": true }`,
   ) {
      super(message);
   }
}

/**
 * A write (or raw SQL) refused because it targets the built-in `logs`
 * environment, which only the server writes. 403, like a frozen config's
 * refusal, but its own kind: the config is not what refused it.
 */
export class BuiltinEnvironmentError extends Error {
   get kind(): "builtin_environment" {
      return "builtin_environment";
   }

   constructor(environmentName: string, action: string) {
      super(
         `The '${environmentName}' environment is built into Publisher and cannot be changed: ${action} is refused. ` +
            `Its store is written only by the server; read it through the '${environmentName}' package.`,
      );
      this.name = "BuiltinEnvironmentError";
   }
}

/**
 * A materialization write refused because simulated materialization is on
 * (`materialize.simulate`): 409 `SIMULATION_ACTIVE`. A simulating server is an
 * authoring server and makes no materialization write on any path, so the
 * request fails the same way until the server restarts without it.
 */
export class SimulationActiveError extends Error {
   get kind(): "simulation_active" {
      return "simulation_active";
   }

   /** `action` names the write as a gerund phrase ("deleting a version"). */
   constructor(readonly action: string) {
      super(
         `${action.charAt(0).toUpperCase()}${action.slice(1)} is refused while simulated materialization is on (PUBLISHER_MATERIALIZE_SIMULATE): this server makes no materialization write. To make it, restart the server with --no-materialize-simulate.`,
      );
      this.name = "SimulationActiveError";
   }
}

/**
 * A main-API request refused because this process's `role` is `build`, which
 * answers only the routes a host drives (routes/role_guard.ts): 403
 * `ROLE_NOT_SERVING`.
 */
export class RoleNotServingError extends Error {
   get kind(): "role_not_serving" {
      return "role_not_serving";
   }

   constructor(method: string, path: string) {
      super(
         `${method} ${path} is refused: this process runs with role "build", which serves no queries and only the routes a host drives. Send it to a process with role "serve".`,
      );
      this.name = "RoleNotServingError";
   }
}

/**
 * A request refused access to a source (403, `reason: ACCESS_DENIED`): an
 * unsatisfied `#(authorize)`, or a gate that could not apply at all. An
 * `#(access_filter)` matching no row is not this; that is a 200 with empty
 * rows.
 */
export class AccessDeniedError extends Error {
   get kind(): "access_denied" {
      return "access_denied";
   }

   /**
    * The source a gate refused, when the refusal names one: what MCP advice
    * reads to say which source needs givens, instead of parsing the message.
    */
   readonly source?: string;

   /**
    * Which kind of gate refused, for the access record (operator-side,
    * never sent): `lock`, an `#(authorize)` lock that does not admit the
    * caller or could not be decided; `row_filter`, a row-level gate that
    * could not apply to this query.
    */
   readonly gate: "lock" | "row_filter";

   /**
    * Set when no gate refused: a `where:` the source inherits could not be
    * verified on it (the inherited-filter guard), with why. The response's
    * `reason` is then `INHERITED_FILTER_UNVERIFIED`.
    */
   readonly inheritedFilter?: InheritedFilterReason;

   constructor(
      message: string,
      options?: {
         source?: string;
         gate?: "lock" | "row_filter";
         inheritedFilter?: InheritedFilterReason;
      },
   ) {
      super(message);
      this.name = "AccessDeniedError";
      if (options?.source !== undefined) this.source = options.source;
      this.gate = options?.gate ?? "lock";
      if (options?.inheritedFilter !== undefined) {
         this.inheritedFilter = options.inheritedFilter;
      }
   }

   /**
    * The gate refusal for `source`. The message names the source and never
    * the gate's logic, and is the same whichever gate refused.
    */
   static forSource(
      source: string,
      gate: "lock" | "row_filter" = "row_filter",
   ): AccessDeniedError {
      return new AccessDeniedError(`Access denied for source "${source}".`, {
         source,
         gate,
      });
   }

   /**
    * The inherited-filter guard's refusal for `source`: the same 403, saying
    * which kind of check failed and that it is not a permission rule. Never
    * the filter's text or the declaring file, which name the model's fields
    * and layout; the server log carries those.
    */
   static inheritedFilterUnverified(
      source: string,
      reason: InheritedFilterReason,
      /** `access_filter`: a row-level gate's condition the model's own text rebinds. */
      kind: "where" | "access_filter" = "where",
   ): AccessDeniedError {
      const what = kind === "where" ? "a where:" : "a row-level access filter";
      return new AccessDeniedError(
         `Access denied for source "${source}": ${what} it inherits from a source it is built from could not be verified here (${INHERITED_FILTER_WHY[reason]}; reason: ${reason}). This is not a permission rule: the model's author can find the filter and the source that declares it in the server log.`,
         { source, gate: "row_filter", inheritedFilter: reason },
      );
   }
}

/** Each inherited-filter reason class, as the caller is told it. */
const INHERITED_FILTER_WHY: Record<InheritedFilterReason, string> = {
   redefined_field:
      "a field it reads is defined again on the way to this source, by rename:, except: or a new definition",
   unrecorded_join: "it reads through a join whose inputs are not recorded",
   unresolved_declaration:
      "the source that declares it could not be found from this model",
   resolution_bound:
      "it is nested past the depth the check follows, or its proof leads back to itself",
   check_failed: "the check itself failed unexpectedly",
};

/**
 * Caller-submitted query text that did not compile, with problem ranges in the
 * text as the caller sent it. Extends MalloyError so class-based compile
 * classification still applies.
 */
export class QueryCompileError extends MalloyError {
   get kind(): "query_compile" {
      return "query_compile";
   }

   constructor(message: string, problems: LogMessage[]) {
      super(message, problems);
      this.name = "QueryCompileError";
   }
}

/**
 * A problem as the query surface returns it: the `/compile` shape minus the
 * document URL, which for query text is a per-request identifier.
 */
function toQueryTextProblem(problem: LogMessage): Pick<
   LogMessage,
   "message" | "severity" | "code"
> & {
   at?: Pick<NonNullable<LogMessage["at"]>, "range">;
} {
   return {
      message: problem.message,
      severity: problem.severity,
      code: problem.code,
      ...(problem.at ? { at: { range: problem.at.range } } : {}),
   };
}

/**
 * A query targeted a source or model outside the package's queryable surface
 * under `queryableSources: "declared"`. 404, not 403: the boundary is
 * identity-free. The generic message reads the same for a hidden target as a
 * missing one, so a gated model offers no existence oracle; ungated models use
 * {@link OffSurfaceError}, which says why.
 */
export class NotQueryableError extends Error {
   get kind(): NotQueryableKind {
      return "not_queryable";
   }

   constructor(message: string) {
      super(message);
      this.name = "NotQueryableError";
   }
}

/**
 * A query-boundary refusal that says why: the target is real but off the
 * published surface, and the message names the fix. Only thrown when the model
 * carries no `#(authorize)` or `#(access_filter)` anywhere, since curation is
 * not access control and there is nothing to hide. Still a 404.
 */
export class OffSurfaceError extends NotQueryableError {
   override get kind(): "off_surface" {
      return "off_surface";
   }

   constructor(message: string) {
      super(message);
      this.name = "OffSurfaceError";
   }
}

export class MaterializationNotFoundError extends Error {
   get kind(): "materialization_not_found" {
      return "materialization_not_found";
   }

   constructor(message: string) {
      super(message);
   }
}

/**
 * Why an index query's source has no ready stored table
 * ({@link IndexSourceUnbuiltError}): `awaiting_build` (none built yet, or none
 * bound, the fallback when nothing more specific is known), `building` (a
 * build is in progress), `failed` (its last build failed) or `refused` (the
 * build plan refused the declaration). A client reads an absent value as
 * `awaiting_build`.
 */
export type IndexSourceUnbuiltReason =
   | "awaiting_build"
   | "building"
   | "failed"
   | "refused";

/** What each {@link IndexSourceUnbuiltReason} says, in the refusal's message. */
const INDEX_SOURCE_UNBUILT_PHRASES: Record<IndexSourceUnbuiltReason, string> = {
   awaiting_build: "it has not been built yet, or is not bound to this version",
   building: "a build of it is in progress",
   failed: "its last build failed",
   refused:
      "this server's build plan refuses to build it (the package's refusedSources says why)",
};

/**
 * An index query (`queryClass: index`) refused because the source it queries
 * declares a stored table of its own (`#(materialize)`, or its own
 * `#@ persist`) and no ready table of it is bound: an index query is answered
 * from that table or not at all, never live against the warehouse. 409
 * `INDEX_SOURCE_UNBUILT`, with `unbuiltReason`: the source's state refuses
 * it, and the same query succeeds once the table is built. Raised only after
 * every governance check has admitted the caller, so it never reveals a
 * source the caller may not query. Names the source as the caller queried
 * it, never a table, a path or a connection.
 */
export class IndexSourceUnbuiltError extends Error {
   get kind(): "index_source_unbuilt" {
      return "index_source_unbuilt";
   }

   constructor(
      /** The name for the caller (query/refused_source_name.ts), undefined for none. */
      readonly sourceName: string | undefined,
      readonly unbuiltReason: IndexSourceUnbuiltReason,
   ) {
      super(
         `${sourceName === undefined ? "This query reads a source that" : `Source "${sourceName}"`} declares a stored table, and index queries on it are answered only from that table, which is not ready: ${INDEX_SOURCE_UNBUILT_PHRASES[unbuiltReason]}. ` +
            `The query was not run against the warehouse. ` +
            (unbuiltReason === "refused"
               ? "It is answered once a change to the package or the server's settings lets the table be built."
               : "Retry once the table is built."),
      );
      this.name = "IndexSourceUnbuiltError";
   }
}

/**
 * Why a reader of an extract was refused ({@link extractUnavailable}):
 * `EXTRACT_AWAITING_BUILD`, no table for the target here (not built, or not yet
 * bound on this replica); `EXTRACT_REFUSED`, the extract was refused when
 * the package loaded, the message saying why. Each answers 409
 * `SOURCE_REFUSED` ({@link SourceRefusedError}), as one past its freshness
 * bound does (`load-table-expired`); the reason is the message's prefix, and
 * the body's `finding` code tells them apart.
 */
export type ExtractUnavailableReason =
   | "EXTRACT_AWAITING_BUILD"
   | "EXTRACT_REFUSED"
   | "EXTRACT_EXPIRED";

/**
 * The target an extract refusal names, in its declaration's form: exactly
 * one of a named query (`queryName`), a view of a source (`sourceName` and
 * `viewName`) or a query-shaped source (`sourceName` alone), and the file
 * that declares it. Never a physical table.
 */
export interface ExtractTargetForm {
   modelPath: string;
   queryName?: string;
   sourceName?: string;
   viewName?: string;
}

/** An extract, as a refusal names it: its target (`<connection>.<name>`) and its declaration. */
export interface ExtractDeclaredBy extends ExtractTargetForm {
   /** `<connection>.<name>`, as `into=` names it. */
   target: string;
}

/**
 * The error body's `extract` with an `EXTRACT_*` reason (the extracts
 * contract's `ExtractUnavailableDetails`): the extract that refused the
 * query, in its declaration's form, and by reason, its refusing finding's
 * code, or the stored field a `timezone:` query read. Never a physical
 * table.
 */
export interface ExtractUnavailableDetails extends ExtractDeclaredBy {
   /** With `EXTRACT_REFUSED`: the refusing finding's code. */
   findingCode?: string;
   /** With `EXTRACT_TIMEZONE_REFUSED`: the stored zone-dependent field, in model names. */
   field?: string;
}

/**
 * Every kind of extract refusal message, each with its phrase (not the
 * refusal metric's `ExtractRefusalReason` label, materialization_metrics.ts).
 */
type ExtractMessageKind =
   | ExtractUnavailableReason
   | "EXTRACT_REFINEMENT_REFUSED"
   | "EXTRACT_TIMEZONE_REFUSED";

/** What each extract refusal's reason says, in its message. */
const EXTRACT_REFUSAL_PHRASES: Record<ExtractMessageKind, string> = {
   EXTRACT_AWAITING_BUILD: "it has no built table here yet",
   EXTRACT_REFUSED: "it was refused when the package loaded",
   EXTRACT_EXPIRED: "its bound generation is past its freshness bound",
   EXTRACT_REFINEMENT_REFUSED:
      "a refinement of it cannot be answered from its stored copy",
   EXTRACT_TIMEZONE_REFUSED:
      "a timezone: query reads a stored truncation its copy holds in the build's zone",
};

/** `<what>` in an extract refusal: `query <q>`, `view <source>.<view>` or `source <source>`. */
function extractWhat(form: ExtractTargetForm): string {
   if (form.sourceName && form.viewName) {
      return `view ${form.sourceName}.${form.viewName}`;
   }
   if (form.queryName) return `query ${form.queryName}`;
   return `source ${form.sourceName ?? ""}`;
}

/**
 * The contract's message for an extract refusal: `<reason>: the extract into
 * <target> (<what> in <file>) cannot answer: <phrase>[ (<detail>)]. Its
 * readers are answered only from its own table, never from its origin or
 * from another table of <connection>.`
 */
function extractRefusalMessage(
   reason: ExtractMessageKind,
   declaredBy: ExtractDeclaredBy,
   detail?: string,
): string {
   return (
      `${reason}: the extract into ${declaredBy.target} (${extractWhat(declaredBy)} in ${declaredBy.modelPath}) cannot answer: ` +
      `${EXTRACT_REFUSAL_PHRASES[reason]}${detail ? ` (${detail})` : ""}. ` +
      `Its readers are answered only from its own table, never from its origin or from another table of ${declaredBy.target.split(".")[0]}.`
   );
}

/** The body's `extract` for `declaredBy`: its target and its one target form. */
function detailsOf(declaredBy: ExtractDeclaredBy): ExtractUnavailableDetails {
   const { target, modelPath, queryName, sourceName, viewName } = declaredBy;
   return {
      target,
      ...(sourceName && viewName
         ? { sourceName, viewName }
         : queryName
           ? { queryName }
           : { sourceName: sourceName ?? "" }),
      modelPath,
   };
}

/**
 * A query that reads an extract's target (`credible.table('orders')` in a
 * package that declares `#(extract) into="credible.orders"`) refused because
 * the extract's table cannot answer it: an extract is never answered live,
 * from its origin or from a same-named table of the managed database. 409
 * `SOURCE_REFUSED` with `finding` (the refusal's own code, or
 * `load-table-unbuilt` with no generation bound) and the body's `extract`.
 * The extract's state refuses the query, and the same query succeeds once
 * the state changes. Names the target as the model writes it and its
 * declaration, never a physical table.
 */
export function extractUnavailable(
   reason: ExtractUnavailableReason,
   /** `<connection>.<name>`, as `into=` names it. */
   target: string,
   /** The target's declaration, in its form, and the file that declares it. */
   declaredBy: ExtractTargetForm,
   /** The `SOURCE_REFUSED` body's `finding`. */
   finding: LoadFinding,
   /** Why, beyond the reason: a refusal's finding, a table's age. */
   detail?: string,
   /** The body's details by reason ({@link ExtractUnavailableDetails}). */
   facts: Pick<ExtractUnavailableDetails, "findingCode"> = {},
): SourceRefusedError {
   const declared = { ...declaredBy, target };
   return new SourceRefusedError(target, finding, {
      details: { ...detailsOf(declared), ...facts },
      message: extractRefusalMessage(reason, declared, detail),
   });
}

/**
 * A reader of an extract whose bound generation is past its freshness bound:
 * `SOURCE_REFUSED` with `finding` (`load-table-expired`), and the body's
 * `extract` naming the extract, as every other extract refusal does, so a
 * client tells it from an expired stored table. Never retried elsewhere.
 */
export function extractExpired(
   /** `<connection>.<name>`, as `into=` names it. */
   target: string,
   /** The target's declaration, in its form, and the file that declares it. */
   declaredBy: ExtractTargetForm,
   /** The `SOURCE_REFUSED` body's `finding` (`load-table-expired`). */
   finding: LoadFinding,
): SourceRefusedError {
   return new SourceRefusedError(target, finding, {
      details: detailsOf({ ...declaredBy, target }),
      message: sourceRefusalMessage(target, finding),
   });
}

/**
 * `Source <name> is refused: <clause> <why>` (`This query is refused: …` with
 * no name to give): the source named once, in the prefix, and the finding's
 * text as a clause about it (`it reads a column its input no longer has.`),
 * never the finding's own sentence, which in the caller's form names `a source`.
 */
function sourceRefusalMessage(
   sourceName: string | undefined,
   finding: LoadFinding,
   readThrough = false,
): string {
   const subject =
      sourceName === undefined ? "This query" : `Source ${sourceName}`;
   return `${subject} is refused: ${refusalClause(finding.code, readThrough)} ${finding.why}`;
}

/**
 * A query that reaches a source refused because an input it reads fails its
 * binding check, or past its freshness bound (docs/inputs.md, §5): 409
 * `SOURCE_REFUSED`, with the finding. Thrown after the access boundary and
 * the gates, and before any statement runs, so a caller a gate denies hears
 * the gate's 403, and nothing reaches the warehouse. Not retried on another
 * replica.
 */
export class SourceRefusedError extends Error {
   get kind(): "source_refused" {
      return "source_refused";
   }

   constructor(
      /**
       * The refused source, as the model names it. In a query's answer, the
       * name for the caller (query/refused_source_name.ts), undefined for none.
       */
      readonly sourceName: string | undefined,
      /** The finding that refused it, in the caller's form (no `detail`). */
      readonly finding: LoadFinding,
      /**
       * An extract that cannot answer ({@link extractUnavailable}): the
       * body's `extract`, and the extract contract's message.
       */
      extract?: { details: ExtractUnavailableDetails; message: string },
      /**
       * The finding is another source's that this one reads (a join, a
       * base), so the message does not pin it on `sourceName` itself.
       */
      readThrough = false,
      /** The input that refused it: for a build's own report, never a caller's. */
      readonly input?: { connectionName: string; handle: string },
      /**
       * No build makes the stored table it waits for while its model is as it is, so
       * no retry is advised. The answer says so in the finding's `why`.
       */
      readonly neverBuilt = false,
   ) {
      super(
         extract?.message ??
            sourceRefusalMessage(sourceName, finding, readThrough),
      );
      this.name = "SourceRefusedError";
      this.extract = extract?.details;
   }

   /** The error body's `extract`, when an extract refused its reader. */
   readonly extract?: ExtractUnavailableDetails;
}

/**
 * A strict publish refused because its inputs fail their binding check
 * (docs/inputs.md, §4): 424 `INPUTS_REFUSED`, with every finding. The package
 * text is fine; what it reads is not. Nothing is published. A capture load
 * whose findings refused its capture answers
 * the same, with those findings: nothing is captured.
 */
export class InputsRefusedError extends Error {
   get kind(): "inputs_refused" {
      return "inputs_refused";
   }

   constructor(
      /** Every finding of the load, in the caller's form. */
      readonly findings: readonly LoadFinding[],
      /** A capture load's own wording: its findings refused the capture. */
      readonly wording?: { message: string; suggestions: readonly string[] },
   ) {
      const errors = findings.filter((f) => f.severity === "error");
      super(
         wording?.message ??
            `The version's inputs fail their binding check (${errors.length} ${errors.length === 1 ? "error" : "errors"}): ${errors
               .map((f) => f.message)
               .join(" ")} Fix the tables it reads, or publish without strict.`,
      );
      this.name = "InputsRefusedError";
   }

   /**
    * Of a new publish: the same refusal, naming the model files that read each
    * missing table. Only the answer to the publish, or to its dry run, gives it
    * ({@link answerToPublish}). What is kept, logged or told elsewhere is this error.
    */
   get withFiles(): InputsRefusedError | undefined {
      return this.#withFiles;
   }
   set withFiles(error: InputsRefusedError) {
      this.#withFiles = error;
   }
   #withFiles?: InputsRefusedError;
}

/** `error` as the answer to a publish gives it: with the files that it can name. */
export const answerToPublish = (error: unknown): unknown =>
   (error instanceof InputsRefusedError && error.withFiles) || error;

/**
 * A host's binding-record push no newer than the generation the version has
 * applied (docs/inputs.md, §3, I13): 409 `INPUTS_GENERATION_STALE`, with the
 * applied generation. Nothing was applied.
 */
export class InputsGenerationStaleError extends Error {
   get kind(): "inputs_generation_stale" {
      return "inputs_generation_stale";
   }

   constructor(
      readonly appliedGeneration: number,
      readonly pushedGeneration: number,
   ) {
      super(
         `The binding record's generation ${pushedGeneration} is not newer than the generation this version has applied, ${appliedGeneration}; nothing was applied. Send the record as it now stands, with a newer generation.`,
      );
      this.name = "InputsGenerationStaleError";
   }
}

/**
 * A query that reaches a model file a published version's load refused
 * (docs/inputs.md, §5): 409 `MODEL_REFUSED`, with the finding. A file is
 * refused only when it, or a file it imports (`load-import-refused`), did not
 * compile on a load with no previous model to keep serving; the rest of the
 * version serves. Not retried on another replica.
 */
export class ModelRefusedError extends Error {
   get kind(): "model_refused" {
      return "model_refused";
   }

   constructor(
      /** The refused file, package-relative. */
      readonly modelPath: string,
      /** The finding that refused it, in the caller's form (no `detail`). */
      readonly finding: LoadFinding,
   ) {
      // The finding's sentence names the file and says it is refused.
      super(`${finding.message} ${finding.why}`);
      this.name = "ModelRefusedError";
   }
}

/**
 * A published version refused whole at load (docs/inputs.md, §4): 422
 * `VERSION_LOAD_REFUSED`, with its findings. Its curation file
 * (`index.malloy`) did not compile (`load-curation-refused`), so what the
 * version publishes is unknown and nothing of it serves.
 */
export class VersionLoadRefusedError extends Error {
   get kind(): "version_load_refused" {
      return "version_load_refused";
   }

   constructor(
      /** The findings that refuse the version, in the caller's form. */
      readonly findings: readonly LoadFinding[],
   ) {
      // Each finding's sentence says the version is refused, and why.
      super(findings.map((f) => `${f.message} ${f.why}`).join(" "));
      this.name = "VersionLoadRefusedError";
   }
}

export class MaterializationConflictError extends Error {
   get kind(): "materialization_conflict" {
      return "materialization_conflict";
   }

   constructor(
      message: string,
      /**
       * The run that holds the package's single active slot, when this is
       * that conflict and the run is known: the body's
       * `activeMaterializationId` and `activeVersion`, so a host can adopt
       * or stop it without parsing the message.
       */
      readonly active?: { materializationId: string; version?: string },
      /**
       * Whether the conflict clears on its own (a run already active, a
       * table another run is writing), so the same request can succeed
       * later: the body's `retry`. False where it lasts until something
       * changes (a package a host manifest serves, a table the versions
       * share), so a retry fails the same way.
       */
      readonly clears: boolean = true,
   ) {
      super(message);
   }
}

/**
 * A caller's drop of a materialized table, refused: the table is in use
 * (`TABLE_IN_USE`), another's (`TABLE_OWNED_ELSEWHERE`), or not provably the
 * package's (`TABLE_OWNERSHIP_UNVERIFIED`). 409 with that `reason`: the
 * table's state, not the request, refuses it, as it does a build refused for
 * the same ownership reasons ({@link TableOwnershipError}).
 */
export class MaterializedTableDropRefusedError extends Error {
   get kind(): "materialized_table_drop_refused" {
      return "materialized_table_drop_refused";
   }

   constructor(
      readonly reason:
         | "TABLE_IN_USE"
         | "TABLE_OWNED_ELSEWHERE"
         | "TABLE_OWNERSHIP_UNVERIFIED",
      message: string,
      /** With `TABLE_IN_USE`: what on this server holds the table, when one thing does. */
      readonly heldBy?: TableHeldBy,
   ) {
      super(message);
   }
}

/**
 * What on this server holds a table a caller's drop refused `TABLE_IN_USE`
 * (the body's `heldBy`): a package's unversioned slot (no `versionId`) or one
 * of its versions, whether a copy of it is loaded here, and how it holds the
 * table: a committed `run` of it names it, a loaded copy is bound to it
 * (`binding`), or the manifest it binds names it, or could not be read
 * (`manifest`).
 */
export interface TableHeldBy {
   packageName: string;
   versionId?: string;
   loaded: boolean;
   via: "run" | "binding" | "manifest";
}

/** A published version, as the `affectedVersions` of a refusal names it. */
export interface AffectedVersion {
   packageName: string;
   versionId: string;
}

/**
 * An environment update that would move storage destinations in which
 * published versions read their tables (`DESTINATION_IN_USE`). Those
 * destinations are as they were; the rest of the request is applied.
 */
export class DestinationInUseError extends Error {
   get kind(): "destination_in_use" {
      return "destination_in_use";
   }

   constructor(
      destinationNames: readonly string[],
      readonly affectedVersions: readonly AffectedVersion[],
   ) {
      const names = destinationNames.map((name) => `'${name}'`).join(", ");
      super(
         `${destinationNames.length === 1 ? "Storage destination" : "Storage destinations"} ${names} ` +
            `${destinationNames.length === 1 ? "was" : "were"} not moved (DESTINATION_IN_USE): published versions read their tables there, or could not be shown not to ` +
            `(${affectedVersions.map((v) => `${v.packageName}@${v.versionId}`).join(", ")}). ` +
            `The rest of the request was applied. Archive those versions, or bind them to ` +
            `tables in another destination, then send the move again.`,
      );
      this.name = "DestinationInUseError";
   }
}

/**
 * A write that found the file other than the caller expected: someone else
 * saved first (`expectedHash` no longer matches), or a create-only write
 * found a file already at the path (`reason` FILE_EXISTS, so a caller
 * choosing a name can tell it to try the next).
 */
export class WriteConflictError extends Error {
   get kind(): "write_conflict" {
      return "write_conflict";
   }

   constructor(
      message: string,
      readonly reason?: "FILE_EXISTS",
   ) {
      super(message);
      this.name = "WriteConflictError";
   }
}

/**
 * A write to a package installed from a `location`, which a reload would
 * discard: a reload fetches the package again from there and replaces its
 * files. 409, `reason` PACKAGE_INSTALLED_FROM_LOCATION: package storage does
 * not keep server-side writes apart from the fetched copy.
 */
export class InstalledFromLocationError extends Error {
   get kind(): "installed_from_location" {
      return "installed_from_location";
   }

   constructor(message: string) {
      super(message);
      this.name = "InstalledFromLocationError";
   }
}

/**
 * A write that was applied and then rolled back because the package would not
 * serve it: 500, the server's failure. The underlying failure is the `cause`
 * and is logged, never put in the message, since it can carry a path.
 */
export class WriteRolledBackError extends Error {
   get kind(): "write_rolled_back" {
      return "write_rolled_back";
   }

   constructor(message: string, options?: ErrorOptions) {
      super(message, options);
      this.name = "WriteRolledBackError";
   }
}

/**
 * A build manifest set on a version (`PUT …/versions/{version}/manifest`) or
 * a package (`PATCH …/packages/{package}`) that could not be fetched or
 * bound. The caller's own input when `problem` says so: nothing at the
 * location, or a fetch the location refused (400), or what is there does not
 * parse or is not a manifest (422). A fetch that could not reach the location
 * is 503 with a `Retry-After`, as a transient database error is. Both are
 * told apart by the classifier a package location's fetch uses. Otherwise the
 * server's (a bind that threw on a manifest that read): 500. Every one answers `reason`
 * `MANIFEST_UNAVAILABLE`. Nothing of it is applied:
 * the `manifestLocation` stays what it was (a PATCH is undone whole), and
 * the package serves what it served before, the manifest it had bound or,
 * with none, live (or this server's own store, where it would restore from
 * it). `applied` says the failure came after the bind began to change what
 * the package serves, so that state has to be put back; the cause is
 * logged with the failure.
 */
export class ManifestBindFailedError extends Error {
   get kind(): "manifest_bind_failed" {
      return "manifest_bind_failed";
   }

   constructor(
      manifestLocation: string,
      cause: unknown,
      readonly applied: boolean,
      readonly problem?: "not_found" | "invalid",
      /**
       * It failed on a transient database error (`isTransientDatabaseError`):
       * 503, since the same manifest may bind in a moment.
       */
      readonly transient: boolean = false,
      /**
       * The fetch failed (nothing was applied): 400 when the location
       * `refused` the read, 503 when it was `unreachable`. The message says
       * which and never the upstream status or errno.
       */
      readonly fetchFailure?: "refused" | "unreachable",
   ) {
      const failure =
         fetchFailure ?? (problem === "not_found" ? "refused" : undefined);
      const detail = failure
         ? fetchFailureWords(failure, cause)
         : cause instanceof Error
           ? cause.message
           : String(cause);
      super(
         `The build manifest ${redactLocation(manifestLocation)} could not be bound ` +
            `(${detail}), so it was not applied: the package serves what ` +
            `it served before.`,
         { cause },
      );
      this.name = "ManifestBindFailedError";
   }
}

/**
 * A write whose reload failed, and whose restore failed too: the package may
 * serve the new text or none. 500, because only an operator can settle it.
 */
export class WriteRollbackFailedError extends Error {
   get kind(): "write_rollback_failed" {
      return "write_rollback_failed";
   }

   constructor(message: string, options?: ErrorOptions) {
      super(message, options);
      this.name = "WriteRollbackFailedError";
   }
}

/**
 * An environment change that was applied, but whose connection rows could not
 * all be saved: those connections serve now and are wrong after a restart.
 * 500, the server's storage failing. The message is server-composed and names
 * only the connections; each underlying failure was logged where it happened.
 */
export class ConnectionSaveError extends Error {
   get kind(): "connection_save" {
      return "connection_save";
   }

   constructor(
      message: string,
      readonly connectionNames: readonly string[],
   ) {
      super(message);
      this.name = "ConnectionSaveError";
   }
}

/** A refusal from a write's post-reload check, worded for the caller. */
export class WriteVerifyError extends Error {
   get kind(): "write_verify" {
      return "write_verify";
   }

   constructor(message: string, options?: ErrorOptions) {
      super(message, options);
      this.name = "WriteVerifyError";
   }
}

export class InvalidStateTransitionError extends Error {
   get kind(): "invalid_state_transition" {
      return "invalid_state_transition";
   }

   constructor(message: string) {
      super(message);
   }
}

/** Temporary refusal (e.g. to stay under `PUBLISHER_MAX_MEMORY_BYTES`): 503, retry with back-off. */
export class ServiceUnavailableError extends Error {
   get kind(): ServiceUnavailableKind {
      return "service_unavailable";
   }

   constructor(message: string, options?: ErrorOptions) {
      super(message, options);
   }
}

/**
 * This server has no room for the request now: its memory limit, its query
 * concurrency cap, or its live-reload connections. The request is fine: a
 * 503 `ADMISSION_REFUSED` to retry later, here or elsewhere.
 */
export class AdmissionRefusedError extends ServiceUnavailableError {
   override get kind(): "admission_refused" {
      return "admission_refused";
   }
}

/**
 * A query read an extract whose destination's catalog could not be read
 * here, with no generation served here before to keep serving: what the
 * catalog holds is not known, so the query is neither answered nor told
 * the extract is unbuilt. A 503 to retry.
 */
export class ExtractCatalogUnreadableError extends ServiceUnavailableError {
   override get kind(): "extract_catalog_unreadable" {
      return "extract_catalog_unreadable";
   }

   readonly retryAfterSeconds = 5;

   constructor(message: string, options?: ErrorOptions) {
      super(message, options);
      this.name = "ExtractCatalogUnreadableError";
   }
}

/** An input that a version's contract waits for, as `GET …/contract` answers it. */
export interface MissingInputAnswer {
   connectionName: string;
   handle: string;
   reason: "table_unreadable" | "sql_refused" | "not_finished";
}

/**
 * `GET …/contract` of a version that has no whole contract: a 404 with no
 * `reason`, and `missingInputs`, empty where no try to capture it has ended.
 */
export class VersionContractNotFoundError extends Error {
   get kind(): "version_contract_not_found" {
      return "version_contract_not_found";
   }

   constructor(
      message: string,
      readonly missingInputs: readonly MissingInputAnswer[],
   ) {
      super(message);
      this.name = "VersionContractNotFoundError";
   }
}

/**
 * A query on a version without the contract that `inputs.policy` `require`
 * asks for (docs/inputs.md, §8): 424 `CONTRACT_REQUIRED`. Another server of
 * the version may have it; here nothing helps until its host names it.
 */
export class ContractRequiredError extends Error {
   get kind(): "contract_required" {
      return "contract_required";
   }

   constructor() {
      super(
         "This server answers a query only on a version whose input contract it has been given, and it has none for this one. Whoever hosts the version names its contract.",
      );
      this.name = "ContractRequiredError";
   }
}

/**
 * A version's contract, or a table that the file that says what callers may
 * see reads, cannot be read now (docs/inputs.md, §2): 503
 * `CONTRACT_UNAVAILABLE` with `detail.reason`. Nothing was changed.
 */
export class ContractUnavailableError extends ServiceUnavailableError {
   override get kind(): "contract_unavailable" {
      return "contract_unavailable";
   }

   constructor(
      message: string,
      readonly why: "storage_unavailable" | "table_unreadable",
      readonly retryAfterSeconds = 5,
   ) {
      super(message);
      this.name = "ContractUnavailableError";
   }
}

/**
 * A query reads an input that no finished check has judged, and the check it
 * waited for did not finish: whether the input still is what its version
 * relies on is not known, so the query is neither run nor refused. A 503 to
 * retry.
 */
export class InputCheckPendingError extends ServiceUnavailableError {
   override get kind(): "input_check_pending" {
      return "input_check_pending";
   }

   readonly retryAfterSeconds: number;

   /** `unread`: the last check was tried and could not read it. */
   constructor(sourceName: string | undefined, unread?: "file" | "input") {
      const subject =
         sourceName === undefined ? "This query" : `Source ${sourceName}`;
      super(
         unread
            ? `${subject} cannot answer yet: ${unread === "file" ? "a file of its package could not be read" : "the last check of something it reads got no answer from its database"}. It is tried again by the first query after a minute. The server's log names it and the reason.`
            : `${subject} cannot answer yet: a table or a SQL source it reads has not been checked since the version was loaded or its connection was edited, and the check has not finished. Retry shortly.`,
      );
      this.retryAfterSeconds = unread ? 60 : 5;
      this.name = "InputCheckPendingError";
   }
}

/** Until the start is done, only the probes, the metrics and `/status` answer. */
export class ServerStartingError extends ServiceUnavailableError {
   override get kind(): "server_starting" {
      return "server_starting";
   }

   readonly retryAfterSeconds = 5;

   constructor() {
      super(
         "This server is still starting: it makes ready every version it holds before it answers. Retry shortly; GET /api/v0/status says how far it is.",
      );
      this.name = "ServerStartingError";
   }
}

/**
 * A query needs a stored table that is past its freshness bound, no longer where its
 * connection or destination points, or gone, and a source it reads must not be answered
 * live. A rebuild repairs it, so a 503 to retry, never a final refusal. It names the
 * source whose table must be rebuilt, and not where that table was. An extract whose
 * destination has moved since its build answers it too, named by its target
 * (`<connection>.<name>`, as `into=` writes it).
 */
export class StoredTableUnavailableError extends ServiceUnavailableError {
   override get kind(): "stored_table_unavailable" {
      return "stored_table_unavailable";
   }

   readonly retryAfterSeconds = 60;

   /** The extract's target, where it is an extract's table. */
   readonly extract?: string;

   constructor(of?: string | { extract: string }) {
      const extract = typeof of === "object" ? of.extract : undefined;
      super(
         extract !== undefined
            ? `The table of the extract into ${extract} must be rebuilt: it was built where its storage destination no longer points, and an extract is never answered live. Try again after the rebuild.`
            : `${of ? `The stored table of source ${of}` : "A stored table that this query reads"} must be rebuilt: it is past its freshness bound, was built where its connection no longer points, or is no longer there, and this query reads a source that must not be answered live. Try again after the rebuild.`,
      );
      this.name = "StoredTableUnavailableError";
      if (extract !== undefined) this.extract = extract;
   }
}

/**
 * A query needs a source that must not be answered live, and this server could not
 * read the manifest that names the version's stored tables, nor has a record of what
 * it named. The manifest is read again every minute, and another server may have it.
 * It names the source, and not where the manifest is.
 */
export class PackageManifestUnavailableError extends ServiceUnavailableError {
   override get kind(): "package_manifest_unavailable" {
      return "package_manifest_unavailable";
   }

   readonly retryAfterSeconds = 60;

   constructor(sourceName?: string) {
      super(
         `${sourceName ? `Source ${sourceName}` : "A source that this query reads"} cannot answer on this server now: the manifest that says where the version's stored tables are could not be read, and this query must not be answered live. Another server may have it. This one reads it again every minute.`,
      );
      this.name = "PackageManifestUnavailableError";
   }
}

/**
 * A route on a managed connection was refused because the package's
 * `#(extract)` declarations could not be read: unread is never "none", so
 * nothing is admitted. A 503 with no Retry-After: a retry fails the same
 * way until the package reloads.
 */
export class ExtractDeclarationsUnreadableError extends ServiceUnavailableError {
   override get kind(): "extract_declarations_unreadable" {
      return "extract_declarations_unreadable";
   }

   constructor(message: string) {
      super(message);
      this.name = "ExtractDeclarationsUnreadableError";
   }
}

/** Raised to the route already classified (an exhausted pool, a DuckDB instance being replaced or lost), with a message written for the caller; never the plain ConnectionError a route builds from a driver's returned text. */
export function isRaisedRefusal(
   error: unknown,
): error is ConnectionError | ServiceUnavailableError {
   return (
      error instanceof ServiceUnavailableError ||
      (error instanceof ConnectionError && error.callerSafe)
   );
}

/**
 * A package load read a table or SQL schema while its database was reachable
 * but had no room for the read (every session this server may open was busy,
 * or the database refused for lack of memory, connections or time), so the
 * load stopped there: a 503 to retry later, never a compile error, since the
 * package itself may be fine.
 */
export class DatabaseBusyError extends ServiceUnavailableError {
   override get kind(): "database_busy" {
      return "database_busy";
   }

   readonly connectionName: string;
   /** The schema read's own error text: what the database said. */
   readonly detail: string;

   /** Whether the read waited out this server's own session cap for the connection, not the database's room. */
   get sessionCapReached(): boolean {
      return databaseBusyMarker(this.detail) === NO_FREE_DATABASE_SESSION;
   }

   constructor(connectionName: string, detail: string) {
      super(
         `Connection '${connectionName}' could not serve a schema read while this package loaded, so the load stopped instead of compiling without it: ${detail}`,
      );
      this.name = "DatabaseBusyError";
      this.connectionName = connectionName;
      this.detail = detail;
   }
}

/**
 * A DuckDB instance invalidated by an internal error is being replaced, or
 * died under this statement: the query never ran to an answer, so a 503 to
 * retry, here once the replacement is up or on another replica. The words
 * "temporarily unavailable" are how a build classifier reads it as transient.
 */
export class DuckDBInstanceReplacingError extends ServiceUnavailableError {
   override get kind(): "duckdb_instance_replacing" {
      return "duckdb_instance_replacing";
   }

   readonly retryAfterSeconds = 5;

   constructor(options?: ErrorOptions) {
      super(DUCKDB_REPLACING_MESSAGE, options);
      this.name = "DuckDBInstanceReplacingError";
   }
}

/**
 * A DuckDB stream returned no rows for `duckdb.streamStallTimeoutMs`, so its
 * statement was interrupted (duckdb_statement_gate.ts): DuckDB 1.5.5 can spin
 * forever in a streaming fetch. The connection is fine and serves the next
 * statement, so a 503 to retry; a build reads it as retryable.
 */
export class DuckDBStreamStalledError extends ServiceUnavailableError {
   override get kind(): "duckdb_stream_stalled" {
      return "duckdb_stream_stalled";
   }

   readonly retryAfterSeconds = 5;

   constructor(stalledMs: number, options?: ErrorOptions) {
      super(
         `A DuckDB stream returned no rows for ${Math.round(stalledMs / 1000)} s, so its statement was interrupted. Retry it; if this repeats, a slow read is outlasting duckdb.streamStallTimeoutMs, which the operator can raise or turn off.`,
         options,
      );
      this.name = "DuckDBStreamStalledError";
   }
}

/**
 * What a package load settles with when the database, or a DuckDB instance
 * being replaced, refused one of its reads: a 503 to retry or restart, never
 * a compile error, since the package itself may be fine.
 */
export type LoadRefusal =
   | ServiceUnavailableError
   | DuckDBInstanceUnrecoverableError;

export function isLoadRefusal(error: unknown): error is LoadRefusal {
   return (
      error instanceof ServiceUnavailableError ||
      error instanceof DuckDBInstanceUnrecoverableError
   );
}

/** Whether `error` is one of the refusals a DuckDB instance's loss or replacement raises. */
export function isDuckDBRefusal(
   error: unknown,
): error is
   | DuckDBInstanceReplacingError
   | DuckDBInstanceUnrecoverableError
   | DuckLakeCatalogUnavailableError {
   return (
      error instanceof DuckDBInstanceReplacingError ||
      error instanceof DuckDBInstanceUnrecoverableError ||
      error instanceof DuckLakeCatalogUnavailableError
   );
}

/** Count `error` once as an answer refused by a DuckDB instance's loss or replacement, or by a setup that crashes it, by the reason code the caller gets; anything else is not counted. */
export function countDuckDBRefusal(error: unknown): void {
   const reason = errorReason(error);
   if (
      (isDuckDBRefusal(error) ||
         error instanceof ConnectionSetupCrashedError) &&
      reason
   ) {
      recordDuckDBRefusal(reason);
   }
}

/**
 * The DuckDB refusal whose own message `message` starts with, for a read that
 * reports a failure only as text (Malloy returns a table's error message).
 * Anchored on the fixed words, so a message quoting them mid-sentence (a table
 * named after one) never matches.
 */
export function duckDBRefusalOfMessage(
   message: string | undefined,
):
   | DuckDBInstanceReplacingError
   | DuckDBInstanceUnrecoverableError
   | DuckLakeCatalogUnavailableError
   | undefined {
   if (!message) return undefined;
   const driverMessage = driverMessageOf(message);
   if (driverMessage.startsWith(DUCKDB_REPLACING_MESSAGE)) {
      return new DuckDBInstanceReplacingError();
   }
   if (driverMessage.startsWith(DUCKDB_UNRECOVERABLE_MESSAGE)) {
      return new DuckDBInstanceUnrecoverableError();
   }
   if (driverMessage.startsWith(DUCKDB_DRAIN_OVERDUE_MESSAGE)) {
      return new DuckDBInstanceUnrecoverableError(DUCKDB_DRAIN_OVERDUE_MESSAGE);
   }
   if (driverMessage.startsWith(DUCKDB_DELETED_FILE_UNMOVED_MESSAGE)) {
      return new DuckDBInstanceUnrecoverableError(
         DUCKDB_DELETED_FILE_UNMOVED_MESSAGE,
      );
   }
   if (driverMessage.startsWith(STORE_UNRECOVERABLE_MESSAGE)) {
      return new StoreUnrecoverableError();
   }
   const lake = DUCKLAKE_CATALOG_UNAVAILABLE_MESSAGE.exec(driverMessage);
   return lake ? new DuckLakeCatalogUnavailableError(lake[1]) : undefined;
}

/** The log and error code for {@link DuckLakeCatalogUnavailableError}, and its kind. */
export const DUCKLAKE_CATALOG_UNAVAILABLE = "ducklake_catalog_unavailable";

/**
 * The typed error's message as a compile's problem or a table's read error
 * quotes it, with the catalog name captured. Anchored: text quoting some other
 * error that happens to contain this (a table named after it) must not match.
 */
export const DUCKLAKE_CATALOG_UNAVAILABLE_MESSAGE =
   /^DuckLake catalog "([^"]+)" is not attached on its DuckDB instance/;

/**
 * A DuckLake catalog is missing from the locked DuckDB instance that should
 * hold it. A locked instance cannot ATTACH again, so the lookup that finds it
 * missing closes that connection and the next lookup opens a fresh instance
 * (connection.ts). A 503 to retry, like a DuckDB instance being replaced,
 * which it is raised beside for the same state. A query routed to a storage
 * destination that hits this answers live (materialization/serve/leg.ts),
 * which reads `code` and the message.
 */
export class DuckLakeCatalogUnavailableError extends ServiceUnavailableError {
   override get kind(): typeof DUCKLAKE_CATALOG_UNAVAILABLE {
      return DUCKLAKE_CATALOG_UNAVAILABLE;
   }

   readonly code = DUCKLAKE_CATALOG_UNAVAILABLE;
   readonly retryAfterSeconds = 5;

   constructor(
      readonly connectionName: string,
      options?: { cause?: unknown },
   ) {
      super(
         `DuckLake catalog "${connectionName}" is not attached on its DuckDB instance; ` +
            `the connection is reopened on the next lookup`,
         options,
      );
      this.name = "DuckLakeCatalogUnavailableError";
   }
}

/**
 * How a database's own message starts when it refused a read at once for
 * lack of sessions: one comes free within moments, so a load reads again
 * ({@link databaseRefusedRead}) before calling the database busy.
 */
const DATABASE_REFUSED_MARKERS = [
   // Postgres: max_connections reached, or the role's own connection limit.
   "sorry, too many clients already",
   "remaining connection slots are reserved",
   "too many connections for role",
   "too many connections for database",
   // Postgres 57P03: the server is starting up, shutting down or recovering
   // (a hot standby not yet consistent included), and accepts no session now.
   "the database system is starting up",
   "the database system is shutting down",
   "the database system is in recovery mode",
   "the database system is not yet accepting connections",
   "the database system is not accepting connections",
   // PgBouncer: its max_client_conn reached.
   "no more connections allowed",
   // MySQL: max_connections reached.
   "Too many connections",
   // A session-mode pooler in front of Postgres (Supavisor): every one of
   // its sessions is taken.
   "(EMAXCONNSESSION)",
] as const;

/**
 * How a database's own message starts when it is reachable but has no
 * capacity for a read right now, each a condition a later attempt can clear.
 * A missing table, a refused credential or bad SQL is not here: those are the
 * package's or the connection's to fix, and still fail the load as before.
 * Matched only at the start of the driver's message, so a name or SQL that a
 * deterministic error quotes (`relation "…" does not exist`) never matches.
 */
const DATABASE_BUSY_MARKERS = [
   ...DATABASE_REFUSED_MARKERS,
   // Not read again, each for its own reason. Postgres's lock table filled
   // up: the same read takes the same locks again, on a database already
   // struggling. The read already waited (the connection's
   // statement_timeout, or the pooler's checkout wait): it would only wait
   // again.
   "out of shared memory",
   "canceling statement due to statement timeout",
   "(ECHECKOUTTIMEOUT)",
] as const;

/**
 * A busy message that starts with a name, so a fixed start cannot match it:
 * MySQL's 1203 (the server-wide `max_user_connections`) and 1226 (the same
 * limit granted to one account, `WITH MAX_USER_CONNECTIONS`).
 */
const MYSQL_USER_CONNECTIONS =
   /^User \S+ (already has more than|has exceeded the) 'max_user_connections' (active connections|resource)/;

/**
 * This server's own per-connection session cap, as a
 * {@link ConnectionPoolExhaustedError} words it ({@link noFreeDatabaseSessionMessage}).
 * Not read again either: it already waited 30 s for a session.
 */
const SESSION_CAP = new RegExp(
   `^Connection '[^']*' ${NO_FREE_DATABASE_SESSION}`,
);

/**
 * What a schema read puts in front of the driver's message: Postgres's table
 * read (`Error fetching schema for <path>: `), a `.sql()` source's read
 * (`Invalid SQL, `), and the `Error: ` an error's string form starts with.
 * Stripped before the markers are matched at the start, in the order
 * `isTransientDatabaseMessage` strips them.
 */
const SCHEMA_READ_PREFIXES = [
   // SQL Server's table read numbers its error, 0 when it has no number, as
   // a session-cap refusal from this server's own broker has none.
   SQLSERVER_UNNUMBERED_SCHEMA_READ,
   /^Error fetching schema for [^:]*: /,
   /^Invalid SQL, /,
   /^Error: /,
];

/** The driver's own message inside a schema read's error. */
function driverMessageOf(message: string): string {
   let driverMessage = message;
   for (const prefix of SCHEMA_READ_PREFIXES) {
      driverMessage = driverMessage.replace(prefix, "");
   }
   return driverMessage;
}

/**
 * A login that a database, or an SSH tunnel, rejected, in each driver's own
 * opening words. A reading keeps the driver's message and no error code, and
 * the message may quote the model's SQL after those words, so only its start
 * is read: an SQL text that holds `token` and `expired` is no login.
 */
const REFUSED_LOGIN = new RegExp(
   "^(?:\\d+: )?(?:" +
      [
         "password authentication failed\\b",
         "login failed\\b",
         // Not `… to database 'd'`, which is a right the login lacks.
         "access denied for user [^\\n]*\\(using password\\b",
         "incorrect username or password\\b",
         "authentication failed\\b",
         "all configured authentication methods failed\\b",
         "invalid_grant\\b",
         "invalid (?:access )?(?:token|credentials?|password)\\b",
         "(?:the )?(?:[a-z]+ ){0,2}(?:token|credentials?|password) (?:has |have |is |are )?(?:been )?(?:expired|invalid)\\b",
      ].join("|") +
      ")",
   "i",
);

/**
 * What this server's own MySQL session guard puts in front of the driver's
 * words when a session does not open (mysql_session_guard.ts).
 */
const MYSQL_SESSION_NOT_OPENED =
   /^MySQL connection "[^"\n]*" could not open a session: /;

const FETCHING_SCHEMA = "Error fetching schema for ";

/**
 * Whether `message`, a schema read's error or a driver's own, starts with a
 * driver's words for a login it rejected. Where the start does not say so, it
 * is not a login failure.
 *
 * `tablePath` is the table that the read asked for, where it is known. A
 * table's read is prefixed with its path, which may hold any words (`"x: login
 * failed"`), so the prefix is then cut by the path itself, and a prefix that
 * names another path settles nothing.
 */
export function saysLoginRefused(message: string, tablePath?: string): boolean {
   let said = message;
   if (tablePath !== undefined && said.startsWith(FETCHING_SCHEMA)) {
      const prefix = [tablePath, redactSecrets(tablePath)]
         .flatMap((path) => [
            `${FETCHING_SCHEMA}${path}: `,
            `${FETCHING_SCHEMA}table ${path}: `,
         ])
         .find((known) => said.startsWith(known));
      if (prefix === undefined) return false;
      said = said.slice(prefix.length);
   }
   return REFUSED_LOGIN.test(
      driverMessageOf(said).replace(MYSQL_SESSION_NOT_OPENED, ""),
   );
}

/** The marker `message` carries when its database was busy, or undefined. */
export function databaseBusyMarker(
   message: string | undefined,
): string | undefined {
   if (!message || hasDeterministicMarker(message)) return undefined;
   const driverMessage = driverMessageOf(message);
   if (SESSION_CAP.test(driverMessage)) return NO_FREE_DATABASE_SESSION;
   if (MYSQL_USER_CONNECTIONS.test(driverMessage)) {
      return "max_user_connections";
   }
   return DATABASE_BUSY_MARKERS.find((marker) =>
      driverMessage.startsWith(marker),
   );
}

/**
 * Whether a schema read that failed with `message` is worth reading again
 * after a short wait: the database refused it at once for lack of sessions,
 * or dropped the session mid-read. A read that still fails after the
 * retries stops the load with a {@link DatabaseBusyError}, a dropped session
 * included (`isTransientDatabaseMessage`): its caller retries the load up
 * to a cap, then reports it with its last error, so a misconfigured host
 * stays visible.
 */
export function databaseRefusedRead(message: string | undefined): boolean {
   if (!message || hasDeterministicMarker(message)) return false;
   const driverMessage = driverMessageOf(message);
   return (
      DATABASE_REFUSED_MARKERS.some((marker) =>
         driverMessage.startsWith(marker),
      ) ||
      MYSQL_USER_CONNECTIONS.test(driverMessage) ||
      driverMessage.startsWith("Connection terminated unexpectedly")
   );
}

/**
 * The memory governor refused to admit a new compiled copy of a package: a
 * 503 the caller answers by placing the package elsewhere, not a fault.
 */
export class PackageAdmissionRefusedError extends ServiceUnavailableError {
   override get kind(): PackageAdmissionKind {
      return "package_admission_refused";
   }
}

/**
 * A dry-run publish refused because the server is already running as many as
 * it allows (`MAX_CONCURRENT_DRY_RUNS`): a 503 like an admission
 * refusal, which a caller answers by retrying or asking another server.
 */
export class DryRunCapacityError extends PackageAdmissionRefusedError {
   override get kind(): "dry_run_capacity" {
      return "dry_run_capacity";
   }
}

/**
 * A response would exceed a server-side size cap (e.g.
 * `PUBLISHER_MAX_QUERY_ROWS`): 413, refine the query or raise the cap, not retry.
 */
export class PayloadTooLargeError extends Error {
   get kind(): PayloadTooLargeKind {
      return "payload_too_large";
   }

   constructor(
      message: string,
      /** Which result cap fired; absent for a request body over its limit. */
      readonly capType?: QueryCapType,
   ) {
      super(message);
      this.name = "PayloadTooLargeError";
   }
}

/**
 * A package archive past a limit no setting changes (2 GiB to download, 8 GiB
 * or 100,000 entries to extract): still 413, but it is not told to raise a cap.
 */
export class ArchiveTooLargeError extends PayloadTooLargeError {
   override get kind(): "archive_too_large" {
      return "archive_too_large";
   }
}

/**
 * A response that could not be serialized at all. Still 413, but distinct so
 * callers are not told to raise a cap: no cap makes it serialize.
 */
export class ResponseUnserializableError extends PayloadTooLargeError {
   override get kind(): "response_unserializable" {
      return "response_unserializable";
   }

   constructor(message: string) {
      super(message, "unserializable");
      // Explicit, so a bundler that mangles class names cannot make it log as its parent.
      this.name = "ResponseUnserializableError";
   }
}

/**
 * A query exceeded `PUBLISHER_QUERY_TIMEOUT_MS` and was aborted: 504, so
 * clients can tell "this query is too expensive" from a retryable 503.
 */
export class QueryTimeoutError extends Error {
   get kind(): "query_timeout" {
      return "query_timeout";
   }

   constructor(message: string) {
      super(message);
   }
}

/**
 * A query whose caller went away (or whose own signal aborted) was cancelled:
 * 499, the status the access record has always written for it. Nobody reads
 * the answer, so routes do not log it. A timeout is never this: the timeout
 * wrapper answers {@link QueryTimeoutError} (504) for an abort it caused.
 */
export class QueryCancelledError extends Error {
   get kind(): "query_cancelled" {
      return "query_cancelled";
   }

   constructor(message: string, options?: { cause?: unknown }) {
      super(message, options);
   }
}

/** The settings that bound a package load, as {@link PackageLoadTimeoutError} names them. */
export type PackageLoadTimeoutSetting =
   | "packageLoad.timeoutMs"
   | "packageLoad.jobTimeoutMs";

/**
 * A package load ran out of time and was cancelled, with nothing committed
 * beyond what `retained` names:
 * the load's deadline (`packageLoad.timeoutMs`) passed, or its compile ran
 * past twice `packageLoad.jobTimeoutMs`. A 504, as a query timeout is. Past
 * the deadline, a retry later can succeed when the time went to waiting
 * (another operation holding the package, a slow database): `retry:
 * same_target`, `scope: copy`. Past the compile bound, the package's own
 * compile is too long, which every server meets: `retry: none`, `scope:
 * all`.
 * `phase` is what the load was doing then, in words.
 */
export class PackageLoadTimeoutError extends Error {
   get kind(): "package_load_timeout" {
      return "package_load_timeout";
   }

   constructor(
      readonly packageName: string,
      readonly phase: string,
      readonly setting: PackageLoadTimeoutSetting,
      readonly limitMs: number,
      /**
       * What the request committed before the load that ran out of time
       * (a same-version publish's new manifest location), or the load wrote
       * before its deadline refused it (a published version's captured
       * contract, stored), which stays. Absent: nothing was committed.
       */
      readonly retained?: string,
      /**
       * How a write whose reload ran out of time was undone (a report
       * write's), in place of "nothing was committed". Absent: not a write.
       */
      readonly rolledBack?: string,
   ) {
      const committed =
         rolledBack ??
         (retained
            ? `nothing else was committed, but ${retained}`
            : "nothing was committed");
      super(
         setting === "packageLoad.timeoutMs"
            ? `Package ${packageName} did not load within packageLoad.timeoutMs (${limitMs} ms): it was ${phase} when the deadline passed, so the load was cancelled and ${committed}. Raise PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS if the package needs longer. [package-load-timeout]`
            : phase === "compiling"
              ? `Package ${packageName} did not load: its compile ran past twice packageLoad.jobTimeoutMs (${limitMs} ms in all), so its package-load worker was stopped, the load was cancelled and ${committed}. Raise PUBLISHER_PACKAGE_LOAD_JOB_TIMEOUT_MS if the package needs longer to compile. [package-load-timeout]`
              : `Package ${packageName} did not load: ${phase} ran past twice packageLoad.jobTimeoutMs (${limitMs} ms in all), so its package-load worker was stopped, the load was cancelled and ${committed}. Raise PUBLISHER_PACKAGE_LOAD_JOB_TIMEOUT_MS if the package needs longer. [package-load-timeout]`,
      );
      this.name = "PackageLoadTimeoutError";
   }
}

// ---------------------------------------------------------------------------
// The error table: one row per error kind, read by both transports.
//
// internalErrorToHttpError (REST) and classifyToolError (MCP, in
// mcp/handler_utils.ts) both answer from ERROR_TABLE, keyed by errorKind(). A
// kind is the error's MOST DERIVED class, so a subclass answers from its own
// row whatever its parent's row says: there is no if-chain whose order decides
// which `instanceof` wins (InvalidArgumentError over BadRequestError,
// OffSurfaceError over NotQueryableError, ConnectionFailedError over
// ConnectionError, ResponseUnserializableError over PayloadTooLargeError). The
// one check that is not a kind, a refused filesystem access on the `cause`
// chain, is REST-only and runs before the table (see internalErrorToHttpError).
//
// Adding a class: give it a `kind` getter returning a new literal, add it to
// ErrorByKind and ERROR_CLASSES, and give it a row; the typecheck fails until
// all three exist. A class that does not override its parent's `kind` answers
// from its parent's row, and errors_mapping.snapshot.spec.ts fails until it
// gets its own.
// ---------------------------------------------------------------------------

type CompileRefusedKind =
   | "compile_refused"
   | "render_tag_refused"
   | "unparseable_text";
type BadRequestKind =
   | "bad_request"
   | "package_archive_invalid"
   | "table_ownership"
   | "build_instructions_invalid"
   | "contract_unreadable"
   | "contract_location_not_allowed"
   | "extract_target_refused"
   | "extract_refinement_refused"
   | "extract_timezone_refused"
   | "extract_describe_origin_refused"
   | "extract_declarations_refused"
   | "version_refused"
   | "duckdb_query_crashed"
   | "invalid_argument"
   | "invalid_model_path"
   | "invalid_query_request"
   | CompileRefusedKind;
type ConnectionKind =
   | "connection"
   | "connection_failed"
   | "session_login_timeout"
   | "connection_pool_exhausted"
   | "query_resources_exhausted"
   | "duckdb_instance_unrecoverable"
   | "connection_setup_crashed"
   | "store_unrecoverable"
   | "result_truncated"
   | "result_shape";
type NotQueryableKind = "not_queryable" | "off_surface";
type PackageAdmissionKind = "package_admission_refused" | "dry_run_capacity";
type ServiceUnavailableKind =
   | "service_unavailable"
   | "admission_refused"
   | "database_busy"
   | "duckdb_instance_replacing"
   | "duckdb_stream_stalled"
   | "ducklake_catalog_unavailable"
   | "extract_catalog_unreadable"
   | "contract_unavailable"
   | "extract_declarations_unreadable"
   | "input_check_pending"
   | "server_starting"
   | "stored_table_unavailable"
   | "package_manifest_unavailable"
   | PackageAdmissionKind;
type PayloadTooLargeKind =
   | "payload_too_large"
   | "response_unserializable"
   | "archive_too_large";

/** Each kind's error type: a class of this module, or a foreign error the mappers recognize. */
interface ErrorByKind {
   package_version: PackageVersionError;
   extract_origin_changed: ExtractOriginChangedError;
   build_plan_unavailable: BuildPlanUnavailableError;
   skill_sets_unavailable: SkillSetsUnavailableError;
   build_plan_refreshing: BuildPlanRefreshingError;
   version_registry_unbound: VersionRegistryUnboundError;
   bad_request: BadRequestError;
   package_archive_invalid: PackageArchiveInvalidError;
   table_ownership: TableOwnershipError;
   build_instructions_invalid: BuildInstructionsInvalidError;
   contract_unreadable: ContractLocationUnreadableError;
   contract_location_not_allowed: ContractLocationNotAllowedError;
   extract_target_refused: ExtractTargetRefusedError;
   extract_refinement_refused: ExtractRefinementRefusedError;
   extract_timezone_refused: ExtractTimezoneRefusedError;
   extract_describe_origin_refused: ExtractDescribeOriginRefusedError;
   extract_declarations_refused: ExtractDeclarationsRefusedError;
   version_refused: VersionRefusedError;
   duckdb_query_crashed: DuckDBQueryCrashedError;
   invalid_argument: InvalidArgumentError;
   compile_refused: CompileRefusedError;
   invalid_model_path: InvalidModelPathError;
   invalid_query_request: InvalidQueryRequestError;
   render_tag_refused: RenderTagRefusedError;
   unparseable_text: UnparseableTextError;
   environment_not_found: EnvironmentNotFoundError;
   package_not_found: PackageNotFoundError;
   model_not_found: ModelNotFoundError;
   version_contract_not_found: VersionContractNotFoundError;
   report_not_found: ReportNotFoundError;
   skill_not_found: SkillNotFoundError;
   workflow_not_found: WorkflowNotFoundError;
   skill_set_not_found: SkillSetNotFoundError;
   conflict: ConflictError;
   connection_not_found: ConnectionNotFoundError;
   table_not_found: TableNotFoundError;
   connection: ConnectionError;
   connection_failed: ConnectionFailedError;
   session_login_timeout: SessionLoginTimeoutError;
   unconfigured_connection: UnconfiguredConnectionError;
   connection_pool_exhausted: ConnectionPoolExhaustedError;
   query_resources_exhausted: QueryResourcesExhaustedError;
   duckdb_instance_unrecoverable: DuckDBInstanceUnrecoverableError;
   store_unrecoverable: StoreUnrecoverableError;
   result_truncated: ResultTruncatedError;
   result_shape: ResultShapeError;
   destination_not_found: DestinationNotFoundError;
   container_not_found: ContainerNotFoundError;
   storage_destination_not_found: StorageDestinationNotFoundError;
   storage_catalog_not_found: StorageCatalogNotFoundError;
   connection_auth: ConnectionAuthError;
   connection_secret_unreadable: ConnectionSecretUnreadableError;
   connection_setup_crashed: ConnectionSetupCrashedError;
   storage_access_denied: StorageAccessDeniedError;
   stored_data_missing: StoredDataMissingError;
   unsupported_catalog_format: UnsupportedCatalogFormatError;
   model_compilation: ModelCompilationError;
   version_files_missing: VersionFilesMissingError;
   package_manifest: PackageManifestError;
   materialization_eligibility: MaterializationEligibilityError;
   chained_upstream_missing: ChainedUpstreamMissingError;
   chained_shape_not_carried: ChainedShapeNotCarriedError;
   contract_capture_failed: ContractCaptureFailedError;
   cut_swap_unsettled: CutSwapUnsettledError;
   fence_stale: FenceStaleError;
   schema_incompatible: SchemaIncompatibleError;
   definition_changed: DefinitionChangedError;
   upstream_connection_unproven: UpstreamConnectionUnprovenError;
   publisher_config: PublisherConfigError;
   server_configuration: ServerConfigurationError;
   frozen_config: FrozenConfigError;
   builtin_environment: BuiltinEnvironmentError;
   simulation_active: SimulationActiveError;
   role_not_serving: RoleNotServingError;
   access_denied: AccessDeniedError;
   query_compile: QueryCompileError;
   not_queryable: NotQueryableError;
   off_surface: OffSurfaceError;
   materialization_not_found: MaterializationNotFoundError;
   materialization_conflict: MaterializationConflictError;
   index_source_unbuilt: IndexSourceUnbuiltError;
   source_refused: SourceRefusedError;
   contract_required: ContractRequiredError;
   inputs_refused: InputsRefusedError;
   inputs_generation_stale: InputsGenerationStaleError;
   model_refused: ModelRefusedError;
   version_load_refused: VersionLoadRefusedError;
   materialized_table_drop_refused: MaterializedTableDropRefusedError;
   destination_in_use: DestinationInUseError;
   write_conflict: WriteConflictError;
   installed_from_location: InstalledFromLocationError;
   write_rolled_back: WriteRolledBackError;
   manifest_bind_failed: ManifestBindFailedError;
   package_fetch_failed: PackageFetchFailedError;
   write_rollback_failed: WriteRollbackFailedError;
   connection_save: ConnectionSaveError;
   write_verify: WriteVerifyError;
   invalid_state_transition: InvalidStateTransitionError;
   service_unavailable: ServiceUnavailableError;
   admission_refused: AdmissionRefusedError;
   database_busy: DatabaseBusyError;
   duckdb_instance_replacing: DuckDBInstanceReplacingError;
   duckdb_stream_stalled: DuckDBStreamStalledError;
   ducklake_catalog_unavailable: DuckLakeCatalogUnavailableError;
   extract_catalog_unreadable: ExtractCatalogUnreadableError;
   contract_unavailable: ContractUnavailableError;
   extract_declarations_unreadable: ExtractDeclarationsUnreadableError;
   input_check_pending: InputCheckPendingError;
   server_starting: ServerStartingError;
   stored_table_unavailable: StoredTableUnavailableError;
   package_manifest_unavailable: PackageManifestUnavailableError;
   package_admission_refused: PackageAdmissionRefusedError;
   dry_run_capacity: DryRunCapacityError;
   payload_too_large: PayloadTooLargeError;
   response_unserializable: ResponseUnserializableError;
   archive_too_large: ArchiveTooLargeError;
   query_timeout: QueryTimeoutError;
   query_cancelled: QueryCancelledError;
   package_load_timeout: PackageLoadTimeoutError;
   // Foreign errors: no class of ours, so recognized by what they are.
   /** A MalloyError from @malloydata/malloy that is not our QueryCompileError. */
   malloy: MalloyError;
   /** A request body body-parser refused (an http-errors error with `expose`). */
   body_parser: Error;
   /**
    * A refused filesystem access (EACCES, EPERM, EROFS) anywhere on the
    * `cause` chain. It wins over the error's own kind: a PackageNotFoundError
    * wrapping an EACCES would otherwise answer 404 and hide which path is
    * unreadable.
    */
   filesystem_access: Error;
   /** Anything else, including a thrown non-Error. */
   unknown: unknown;
}

/** A stable name for what an error is, shared by every transport that answers it. */
export type ErrorKind = keyof ErrorByKind;
type ForeignKind = "malloy" | "body_parser" | "filesystem_access" | "unknown";
type ClassKind = Exclude<ErrorKind, ForeignKind>;

/**
 * The class each class kind belongs to. An error's `kind` is trusted only when
 * the error is an instance of this class, so a foreign error that happens to
 * carry a `kind` string is not mistaken for one of ours. The conditional type
 * fails the typecheck for a class whose `kind` cannot return its key.
 */
const ERROR_CLASSES: {
   [K in ClassKind]: K extends ErrorByKind[K]["kind"]
      ? abstract new (...args: never[]) => ErrorByKind[K]
      : never;
} = {
   package_version: PackageVersionError,
   extract_origin_changed: ExtractOriginChangedError,
   build_plan_unavailable: BuildPlanUnavailableError,
   skill_sets_unavailable: SkillSetsUnavailableError,
   build_plan_refreshing: BuildPlanRefreshingError,
   version_registry_unbound: VersionRegistryUnboundError,
   bad_request: BadRequestError,
   package_archive_invalid: PackageArchiveInvalidError,
   table_ownership: TableOwnershipError,
   build_instructions_invalid: BuildInstructionsInvalidError,
   contract_unreadable: ContractLocationUnreadableError,
   contract_location_not_allowed: ContractLocationNotAllowedError,
   extract_target_refused: ExtractTargetRefusedError,
   extract_refinement_refused: ExtractRefinementRefusedError,
   extract_timezone_refused: ExtractTimezoneRefusedError,
   extract_describe_origin_refused: ExtractDescribeOriginRefusedError,
   extract_declarations_refused: ExtractDeclarationsRefusedError,
   version_refused: VersionRefusedError,
   duckdb_query_crashed: DuckDBQueryCrashedError,
   invalid_argument: InvalidArgumentError,
   compile_refused: CompileRefusedError,
   invalid_model_path: InvalidModelPathError,
   invalid_query_request: InvalidQueryRequestError,
   render_tag_refused: RenderTagRefusedError,
   unparseable_text: UnparseableTextError,
   environment_not_found: EnvironmentNotFoundError,
   package_not_found: PackageNotFoundError,
   model_not_found: ModelNotFoundError,
   version_contract_not_found: VersionContractNotFoundError,
   report_not_found: ReportNotFoundError,
   skill_not_found: SkillNotFoundError,
   workflow_not_found: WorkflowNotFoundError,
   skill_set_not_found: SkillSetNotFoundError,
   conflict: ConflictError,
   connection_not_found: ConnectionNotFoundError,
   table_not_found: TableNotFoundError,
   connection: ConnectionError,
   connection_failed: ConnectionFailedError,
   session_login_timeout: SessionLoginTimeoutError,
   unconfigured_connection: UnconfiguredConnectionError,
   connection_pool_exhausted: ConnectionPoolExhaustedError,
   query_resources_exhausted: QueryResourcesExhaustedError,
   duckdb_instance_unrecoverable: DuckDBInstanceUnrecoverableError,
   store_unrecoverable: StoreUnrecoverableError,
   result_truncated: ResultTruncatedError,
   result_shape: ResultShapeError,
   destination_not_found: DestinationNotFoundError,
   container_not_found: ContainerNotFoundError,
   storage_destination_not_found: StorageDestinationNotFoundError,
   storage_catalog_not_found: StorageCatalogNotFoundError,
   connection_auth: ConnectionAuthError,
   connection_secret_unreadable: ConnectionSecretUnreadableError,
   connection_setup_crashed: ConnectionSetupCrashedError,
   storage_access_denied: StorageAccessDeniedError,
   stored_data_missing: StoredDataMissingError,
   unsupported_catalog_format: UnsupportedCatalogFormatError,
   model_compilation: ModelCompilationError,
   version_files_missing: VersionFilesMissingError,
   package_manifest: PackageManifestError,
   materialization_eligibility: MaterializationEligibilityError,
   chained_upstream_missing: ChainedUpstreamMissingError,
   chained_shape_not_carried: ChainedShapeNotCarriedError,
   contract_capture_failed: ContractCaptureFailedError,
   cut_swap_unsettled: CutSwapUnsettledError,
   fence_stale: FenceStaleError,
   schema_incompatible: SchemaIncompatibleError,
   definition_changed: DefinitionChangedError,
   upstream_connection_unproven: UpstreamConnectionUnprovenError,
   publisher_config: PublisherConfigError,
   server_configuration: ServerConfigurationError,
   frozen_config: FrozenConfigError,
   builtin_environment: BuiltinEnvironmentError,
   simulation_active: SimulationActiveError,
   role_not_serving: RoleNotServingError,
   access_denied: AccessDeniedError,
   query_compile: QueryCompileError,
   not_queryable: NotQueryableError,
   off_surface: OffSurfaceError,
   materialization_not_found: MaterializationNotFoundError,
   materialization_conflict: MaterializationConflictError,
   index_source_unbuilt: IndexSourceUnbuiltError,
   source_refused: SourceRefusedError,
   contract_required: ContractRequiredError,
   inputs_refused: InputsRefusedError,
   inputs_generation_stale: InputsGenerationStaleError,
   model_refused: ModelRefusedError,
   version_load_refused: VersionLoadRefusedError,
   materialized_table_drop_refused: MaterializedTableDropRefusedError,
   destination_in_use: DestinationInUseError,
   write_conflict: WriteConflictError,
   installed_from_location: InstalledFromLocationError,
   write_rolled_back: WriteRolledBackError,
   manifest_bind_failed: ManifestBindFailedError,
   package_fetch_failed: PackageFetchFailedError,
   write_rollback_failed: WriteRollbackFailedError,
   connection_save: ConnectionSaveError,
   write_verify: WriteVerifyError,
   invalid_state_transition: InvalidStateTransitionError,
   service_unavailable: ServiceUnavailableError,
   admission_refused: AdmissionRefusedError,
   database_busy: DatabaseBusyError,
   duckdb_instance_replacing: DuckDBInstanceReplacingError,
   duckdb_stream_stalled: DuckDBStreamStalledError,
   ducklake_catalog_unavailable: DuckLakeCatalogUnavailableError,
   extract_catalog_unreadable: ExtractCatalogUnreadableError,
   contract_unavailable: ContractUnavailableError,
   extract_declarations_unreadable: ExtractDeclarationsUnreadableError,
   input_check_pending: InputCheckPendingError,
   server_starting: ServerStartingError,
   stored_table_unavailable: StoredTableUnavailableError,
   package_manifest_unavailable: PackageManifestUnavailableError,
   package_admission_refused: PackageAdmissionRefusedError,
   dry_run_capacity: DryRunCapacityError,
   payload_too_large: PayloadTooLargeError,
   response_unserializable: ResponseUnserializableError,
   archive_too_large: ArchiveTooLargeError,
   query_timeout: QueryTimeoutError,
   query_cancelled: QueryCancelledError,
   package_load_timeout: PackageLoadTimeoutError,
};

/** Every class kind's class, for a spec that checks each declares its own `kind`. */
export const ERROR_CLASSES_FOR_TESTS: Readonly<
   Record<ClassKind, abstract new (...args: never[]) => Error>
> = ERROR_CLASSES;

/** What `error` is, for the error table. */
export function errorKind(error: unknown): ErrorKind {
   if (error instanceof Error) {
      if (filesystemAccessFailure(error)) return "filesystem_access";
      const kind = (error as { kind?: unknown }).kind;
      if (
         typeof kind === "string" &&
         Object.hasOwn(ERROR_CLASSES, kind) &&
         error instanceof ERROR_CLASSES[kind as ClassKind]
      ) {
         return kind as ClassKind;
      }
      if (error instanceof MalloyError) return "malloy";
      if (bodyParserClientStatus(error) !== undefined) return "body_parser";
   }
   return "unknown";
}

/** A line {@link internalErrorToHttpError} logs, where the body stops carrying the detail. */
interface LogLine {
   summary: string;
   level: "warn" | "error";
}

/** Where an MCP tool failed, for advice that names it. */
export interface McpSite {
   /** The operation that failed, e.g. `executeQuery`. */
   operation: string;
   /** The resource it failed on, e.g. `env/package`. */
   identifier: string;
}

/**
 * The agent-facing answer to an error over MCP.
 *
 * - `fixed`: this message (the error's own when absent) and these suggestions;
 *   `log` names the summary logged, as `<log> during <operation>`, when the
 *   error's text is withheld from the agent.
 * - `not_found`: the generic "Resource not found" for the site's identifier.
 * - `environment_not_found`: the environments that do exist, when the error
 *   carries them; otherwise `not_found`.
 * - `malloy`: the Malloy advice, refined by what the error says it is
 *   (mcp/error_messages.ts getMalloyErrorDetails).
 * - `internal`: reported as an unexpected internal failure.
 */
export type McpAdvice<E> =
   | {
        advice: "fixed";
        message?: (error: E, site: McpSite) => string;
        suggestions: readonly string[] | ((error: E) => readonly string[]);
        log?: string;
     }
   | { advice: "not_found" }
   | { advice: "environment_not_found" }
   | { advice: "malloy" }
   | { advice: "internal" };

/**
 * Which part of an MCP setup request (environment, package, model) a setup
 * failure names, for mapQuerySetupError. `resource` is the whole
 * `env/package/model`. Absent: the failure is reported as an internal setup
 * fault rather than classified.
 */
export type McpSetupScope = "environment" | "package" | "model" | "resource";

/** One row of the error table. */
export interface ErrorMapping<E> {
   /** The HTTP status, or how the error decides it. */
   status: number | ((error: E) => number);
   /** The HTTP body's message; the error's own when absent. */
   message?: string | ((error: E) => string);
   /** The HTTP body's `reason`, for a caller that branches on it. */
   reason?: ErrorReason | ((error: E) => ErrorReason | undefined);
   /**
    * The body's `retry`: whether to send the request again, and where. Every
    * row has one, so a new error cannot ship without saying.
    */
   retry: ErrorRetry | ((error: E) => ErrorRetry);
   /** The body's `scope`: this copy's failure alone, or every copy's. */
   scope: ErrorScope | ((error: E) => ErrorScope);
   /** The HTTP body's `refusalReason`, beside `reason: MATERIALIZATION_REFUSED`. */
   refusalReason?: (error: E) => string | undefined;
   /** The HTTP body's `extract`, beside an `EXTRACT_*` reason. */
   extract?: (error: E) => ExtractUnavailableDetails | undefined;
   /** The HTTP body's `extractFindings`: a declaration refusal's findings. */
   extractFindings?: (error: E) => readonly ExtractDeclarationFinding[];
   /** The HTTP body's `capType`, on a 413 for a result over a cap. */
   capType?: (error: E) => QueryCapType | undefined;
   /** The HTTP body's `cause`, beside `reason: QUERY_RESOURCES_EXHAUSTED`. */
   cause?: (error: E) => QueryResourcesExhaustedCause | undefined;
   /** The HTTP body's `inputFindings`, beside `reason: INPUTS_REFUSED` or `VERSION_LOAD_REFUSED`. */
   inputFindings?: (error: E) => LoadFinding[] | undefined;
   /** The HTTP body's `finding`, beside `reason: SOURCE_REFUSED` or `MODEL_REFUSED`. */
   finding?: (error: E) => LoadFinding | undefined;
   /** The HTTP body's `appliedGeneration`, beside `reason: INPUTS_GENERATION_STALE`. */
   appliedGeneration?: (error: E) => number | undefined;
   /** The HTTP body's `missingInputs`, on the 404 of a version's contract. */
   missingInputs?: (error: E) => readonly MissingInputAnswer[] | undefined;
   /** The HTTP body's `detail`, beside `reason: CONTRACT_UNREADABLE` or `CONTRACT_UNAVAILABLE`. */
   detail?: (error: E) => { reason: string } | undefined;
   /** The HTTP body's `unbuiltReason`, beside `reason: INDEX_SOURCE_UNBUILT`. */
   unbuiltReason?: (error: E) => IndexSourceUnbuiltReason | undefined;
   /** The HTTP body's `heldBy`, beside `reason: TABLE_IN_USE`. */
   heldBy?: (error: E) => TableHeldBy | undefined;
   /** The HTTP body's `affectedVersions`, beside `reason: DESTINATION_IN_USE`. */
   affectedVersions?: (error: E) => readonly AffectedVersion[] | undefined;
   /**
    * The HTTP body's `activeMaterializationId` and `activeVersion`, beside
    * `reason: MATERIALIZATION_CONFLICT` for the single active run.
    */
   active?: (
      error: E,
   ) => { materializationId: string; version?: string } | undefined;
   /** Logged server-side by the HTTP mapping (unless the caller passed `log: false`). */
   log?: LogLine | ((error: E) => LogLine | undefined);
   /** The HTTP body also carries the compile problems. */
   problems?: (error: E) => HttpErrorAnswer["json"]["problems"];
   /** Response headers to send with the error (Retry-After on a 503). */
   headers?: (error: E) => Record<string, string> | undefined;
   mcp: McpAdvice<E>;
   mcpSetup?: McpSetupScope;
}

/** What a SOURCE_REFUSED for a stored table of its own says, by finding code. */
const STORED_TABLE_SUGGESTIONS: Readonly<Record<string, string>> = {
   "load-table-expired": "a stored table it reads is past its freshness bound",
   "load-table-unbuilt": "a stored table it reads has not been built yet",
   "load-table-withdrawn":
      "a stored table it reads was taken out of serving because it no longer matches its build",
};

const UNHANDLED_LOG: LogLine = {
   summary: "Unhandled internal error",
   level: "error",
};

/** A failure this module has no specific answer for: a generalized 500, reported as internal over MCP. */
const UNHANDLED = {
   status: 500,
   retry: "same_target",
   scope: "copy",
   message: GENERIC_INTERNAL_MESSAGE,
   log: UNHANDLED_LOG,
   mcp: { advice: "internal" },
} as const satisfies ErrorMapping<unknown>;

const NOT_TRANSIENT_CHANGE_QUERY =
   "This is not transient. The same query will fail the same way, so change the query rather than retrying it.";

/**
 * Remediation for an admission refusal. It covers both the memory governor
 * and the concurrency slots, so the wording names both.
 */
export const BACK_PRESSURE_SUGGESTIONS: readonly string[] = [
   "Retry once the publisher is below its configured memory or concurrency limit.",
   "If this persists, raise the limit or scale up the pod.",
];

/** Seconds a busy database's 503 asks a caller to wait, sent as Retry-After. */
const ADMISSION_RETRY_AFTER = { "Retry-After": "5" } as const;

/**
 * The Retry-After an `ADMISSION_REFUSED` 503 sends, in whole seconds: from
 * 5 to 10, uniformly. One back-pressure episode refuses every caller at
 * once, so a fixed wait would bring them all back in the same second.
 */
export function admissionRetryAfterSeconds(): number {
   return 5 + Math.floor(Math.random() * 6);
}

const BACK_PRESSURE = {
   status: 503,
   retry: "same_target",
   scope: "copy",
   reason: "ADMISSION_REFUSED",
   headers: () => ({ "Retry-After": String(admissionRetryAfterSeconds()) }),
   mcp: { advice: "fixed", suggestions: BACK_PRESSURE_SUGGESTIONS },
   mcpSetup: "resource",
} as const satisfies ErrorMapping<ServiceUnavailableError>;

const TOO_LARGE = {
   status: 413,
   retry: "none",
   scope: "all",
   capType: (error: PayloadTooLargeError) => error.capType,
   mcp: {
      advice: "fixed",
      // The message already says to refine the query; this adds that it is
      // not transient, which is why it is a 413 and not the retryable 503.
      suggestions: [
         NOT_TRANSIENT_CHANGE_QUERY,
         "If it is already minimal, raise the configured cap named in the message.",
      ],
   },
} as const satisfies ErrorMapping<PayloadTooLargeError>;

/** A request the caller must change: 400, with Malloy advice over MCP. */
const BAD_REQUEST = {
   status: 400,
   retry: "none",
   scope: "all",
   mcp: { advice: "malloy" },
} as const satisfies ErrorMapping<BadRequestError>;

const NOT_FOUND = {
   status: 404,
   retry: "none",
   scope: "all",
   mcp: { advice: "not_found" },
} as const satisfies ErrorMapping<Error>;

/**
 * Whether a plain connection failure clears: a DuckDB instance being
 * replaced, or a transport failure the driver's codes or messages call
 * transient, does; a lost instance, or a statement the warehouse rejected,
 * does not. The same reading `databaseFailureClass` gives such an error,
 * from this module's classes and the driver rules (driver_errors.ts).
 */
function connectionRetry(error: ConnectionError): ErrorRetry {
   const refusal = isDuckDBRefusal(error)
      ? error
      : duckDBRefusalOfMessage(error.message);
   if (refusal) {
      return refusal instanceof DuckDBInstanceUnrecoverableError
         ? "none"
         : "same_target";
   }
   return isTransientDriverFailure(error) ? "same_target" : "none";
}

/** A server-authored message is returned; a driver's is logged and generalized. */
const CONNECTION = {
   status: 502,
   retry: connectionRetry,
   scope: "all",
   // It can name an internal host, echo SQL, or act as a failure-mode oracle.
   // This also hides a statement the warehouse rejected (for every dialect but
   // Postgres and BigQuery, and Snowflake's data exceptions, syntax errors and
   // invalid identifiers, see statementRejection), because ConnectionError does not distinguish a
   // rejected statement from a transport failure.
   message: (error: ConnectionError) =>
      error.callerSafe ? error.message : GENERIC_UPSTREAM_MESSAGE,
   log: (error: ConnectionError): LogLine | undefined =>
      error.callerSafe
         ? undefined
         : { summary: "Upstream connection error", level: "warn" },
   mcp: { advice: "internal" },
} as const satisfies ErrorMapping<ConnectionError>;

/**
 * The table. Typed as a mapped type over every kind, so a kind with no row,
 * or a row for a kind that does not exist, fails the typecheck.
 */
export const ERROR_TABLE: { [K in ErrorKind]: ErrorMapping<ErrorByKind[K]> } = {
   package_version: {
      retry: (error) =>
         error.reason === "VERSION_BUILDING" ||
         error.reason === "DELETE_INCOMPLETE" ||
         // The package's files changed under the publish: once they stop
         // changing, the same publish succeeds.
         error.reason === "PACKAGE_TREE_CHANGED"
            ? "same_target"
            : error.reason === "VERSION_NOT_FOUND"
              ? // A copy may not have loaded the version yet.
                "other_replica"
              : "none",
      scope: (error) => (error.reason === "VERSION_NOT_FOUND" ? "copy" : "all"),
      status: (error) => error.status,
      reason: (error) => error.reason,
      mcp: {
         // An unknown, archived or malformed version, or no `latest` yet.
         // Not transient and not the model's fault; the message says which.
         advice: "fixed",
         suggestions: (error) =>
            error.reason === "DELETE_INCOMPLETE"
               ? [
                    "The delete stopped part-way: something it owns could not be reclaimed yet (a table drop failed, or a build is still running). Repeating the same delete completes it once that clears.",
                 ]
               : error.reason === "PACKAGE_TREE_CHANGED"
                 ? [
                      "This is transient: the package's files changed while the version was being published. Publish it again once its files stop changing.",
                   ]
                 : [
                      "This is not transient: retrying fails the same way until the package's versions change.",
                      "The MCP tools serve the package's latest version. A package whose versions have no latest yet must have one made latest (PUT .../packages/{package}/latest) before these tools can read it.",
                   ],
      },
      // A package with versions and no `latest` yet: its own message.
      mcpSetup: "package",
   },
   bad_request: BAD_REQUEST,
   package_archive_invalid: {
      retry: "none",
      scope: "all",
      status: 400,
      reason: "PACKAGE_ARCHIVE_INVALID",
      // Raised by a route that names a location, never while a model is set up.
      mcpSetup: "resource",
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is not transient: the archive at the location is not a zip this server will extract (it is not a zip, is corrupt, or holds a symbolic link). Publish a valid archive.",
         ],
      },
   },
   // The location is shared by every copy, as a database is: an unreachable
   // one is CONNECTION_FAILED's same_target/all, a refusal lasts until the
   // location or its credential changes.
   package_fetch_failed: {
      retry: (error) =>
         error.failure === "unreachable" ? "same_target" : "none",
      scope: "all",
      status: (error) => (error.failure === "refused" ? 424 : 502),
      reason: "PACKAGE_FETCH_FAILED",
      // As a manifest's unreachable 503 says: a retry may clear it.
      headers: (error) =>
         error.failure === "unreachable" ? { "Retry-After": "5" } : undefined,
      // Raised by a route that names a location, never while a model is set up.
      mcpSetup: "resource",
      mcp: {
         advice: "fixed",
         suggestions: [
            "The package's location could not be fetched. When the message says the location did not serve it, fix the location or its credential (a signed URL may have expired) and send again; when it says the location could not be reached, send it again shortly.",
         ],
      },
   },
   extract_declarations_refused: {
      ...BAD_REQUEST,
      extractFindings: (error) => error.findings,
   },
   version_refused: {
      ...BAD_REQUEST,
      mcpSetup: "resource",
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is not transient: this server refuses the version as it was published, and only a new version cures it. The message says why.",
         ],
      },
   },
   extract_describe_origin_refused: {
      retry: "none",
      scope: "all",
      status: 400,
      reason: "EXTRACT_DESCRIBE_ORIGIN_REFUSED",
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is not transient. A publisher proxy's extract origin is never a DuckDB, DuckLake or MotherDuck connection: DuckDB reads files when it describes a query.",
         ],
      },
   },
   build_instructions_invalid: {
      retry: "none",
      scope: "all",
      status: 400,
      reason: "BUILD_INSTRUCTIONS_INVALID",
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is not transient. The request's build instructions or body fail the same way until they change; the message names what is wrong.",
         ],
      },
   },
   contract_unreadable: {
      retry: "none",
      scope: "all",
      status: 424,
      reason: "CONTRACT_UNREADABLE",
      detail: ({ why }) => (why ? { reason: why } : undefined),
      // Raised by a host's route, never while a model is set up.
      mcpSetup: "resource",
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is a host's write, not a query: the contractLocation it names holds no contract this server can read. The message says why.",
            "Nothing the request named was recorded. Name a location that holds a contract that a publish or a reload with strict=true returned, and send again. When the version's own recorded contract cannot be read either, send the right file or publish a new version.",
         ],
      },
   },
   contract_location_not_allowed: {
      retry: "none",
      scope: "all",
      status: 424,
      reason: "CONTRACT_LOCATION_NOT_ALLOWED",
      // Raised by a host's route, never while a model is set up.
      mcpSetup: "resource",
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is a host's write, not a query: the contractLocation it names is outside where this server may read a contract. The message says why.",
            "Name a location under this server's package storage or a contractLocationRoots root, with no . or .. segment, percent-encoding or control character. Nothing the request named was recorded.",
         ],
      },
   },
   extract_target_refused: {
      retry: "none",
      scope: "all",
      status: 400,
      reason: "EXTRACT_TARGET_REFUSED",
      // Raised by a route the caller chose, never while a model is set up.
      mcpSetup: "resource",
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is not transient. This table is the database's own, not the package's extract, which the package reads only through its models: query a source over the target's .table() instead, or read the table on the environment's connection, which reads the database as it is.",
         ],
      },
   },
   extract_timezone_refused: {
      retry: "none",
      scope: "all",
      status: 400,
      reason: "EXTRACT_TIMEZONE_REFUSED",
      extract: (error) => error.details(),
      // Raised as a query runs, never while its model is set up.
      mcpSetup: "resource",
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is not transient. The query sets timezone: and reads a time truncation an extract's copy stored in its build's zone, which no time zone can be applied to afterwards; the message names the field. Run it without timezone:, or read the field another way.",
         ],
      },
   },
   extract_refinement_refused: {
      retry: "none",
      scope: "all",
      status: 400,
      reason: "EXTRACT_REFINEMENT_REFUSED",
      extract: (error) => error.details(),
      // Raised as a query runs, never while its model is set up.
      mcpSetup: "resource",
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is not transient. The query calls an extract's target, answered only from its stored copy, in a way the copy cannot answer; the message names what it needs. Call the target as written, refine only what it outputs, or query its source another way.",
         ],
      },
   },
   duckdb_query_crashed: {
      retry: "none",
      scope: "all",
      status: 400,
      reason: "CONNECTION_CRASHED_BY_QUERY",
      mcp: {
         advice: "fixed",
         suggestions: [
            "This request crashed the connection's database engine. Do not resend it unchanged or with cosmetic edits: each run takes the connection down again.",
            "Report it to the operator with the request.",
         ],
      },
   },
   table_ownership: {
      retry: "none",
      scope: "all",
      status: 409,
      reason: (error) =>
         error.code === "table_ownership_unverified"
            ? "TABLE_OWNERSHIP_UNVERIFIED"
            : "TABLE_OWNED_ELSEWHERE",
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is not transient. The table at this name= is not this package's, or who holds it could not be read, so the build fails the same way until that changes.",
            "Choose a name= no other package or table uses, or have the table's holder release it.",
         ],
      },
   },
   // A malformed argument that is not about Malloy, so it must not get the
   // Malloy advice. BadRequestError keeps it: that class also wraps genuine
   // query-time compile failures, which do want the Malloy advice.
   invalid_argument: {
      retry: "none",
      scope: "all",
      status: 400,
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is not transient. The same arguments will fail the same way, so change them rather than retrying.",
            "The message above names what was wrong. If it names an expected format, use that format exactly.",
         ],
      },
   },
   compile_refused: BAD_REQUEST,
   invalid_model_path: BAD_REQUEST,
   invalid_query_request: BAD_REQUEST,
   render_tag_refused: BAD_REQUEST,
   unparseable_text: BAD_REQUEST,
   server_configuration: {
      retry: "none",
      scope: "all",
      status: 500,
      log: { summary: "Server configuration error", level: "warn" },
      mcp: { advice: "internal" },
   },
   frozen_config: {
      status: 403,
      mcp: { advice: "internal" },
      retry: "none",
      scope: "all",
   },
   builtin_environment: {
      retry: "none",
      scope: "all",
      status: 403,
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is not transient: the logs environment is built into Publisher and is never written or queried with raw SQL, so retrying fails the same way.",
            "Read it through the `logs` package (for example execute_query on its `queries` source), and make the change in another environment.",
         ],
      },
   },
   simulation_active: {
      retry: "none",
      scope: "all",
      status: 409,
      reason: "SIMULATION_ACTIVE",
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is not transient: the server runs simulated materialization, which makes no materialization write, so retrying fails the same way.",
            "Simulation is for authoring; a real build, drop or manifest binding needs a server started without it (--no-materialize-simulate).",
         ],
      },
   },
   role_not_serving: {
      retry: "other_replica",
      scope: "copy",
      status: 403,
      reason: "ROLE_NOT_SERVING",
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is not transient: this process is a build process and serves no queries, so retrying fails the same way.",
            "Send the request to a process started with role serve.",
         ],
      },
   },
   access_denied: {
      retry: "none",
      scope: "all",
      status: 403,
      // Every gate 403, a gate that could not be decided included: the caller
      // learns nothing the status does not already say. An inherited filter
      // that could not be verified is no gate's, and says so.
      reason: (error) =>
         error.inheritedFilter !== undefined
            ? "INHERITED_FILTER_UNVERIFIED"
            : "ACCESS_DENIED",
      mcp: { advice: "malloy" },
      // The #(authorize) gate fires at query time, not setup, but a denial
      // must never surface as an opaque internal error.
      mcpSetup: "resource",
   },
   // A server that does not host the environment: a routing problem, worth
   // sending to another copy (api-doc.yaml's TABLE_NOT_FOUND note).
   environment_not_found: {
      retry: "other_replica",
      scope: "copy",
      status: 404,
      reason: "ENVIRONMENT_NOT_FOUND",
      mcp: { advice: "environment_not_found" },
      mcpSetup: "environment",
   },
   // Like an environment: a copy may not have loaded the package yet.
   package_not_found: {
      ...NOT_FOUND,
      retry: "other_replica",
      scope: "copy",
      reason: "PACKAGE_NOT_FOUND",
      mcpSetup: "package",
   },
   model_not_found: { ...NOT_FOUND, mcpSetup: "model" },
   version_contract_not_found: {
      status: 404,
      mcp: { advice: "internal" },
      retry: "none",
      scope: "all",
      missingInputs: (error) => error.missingInputs,
   },
   report_not_found: {
      status: 404,
      mcp: { advice: "internal" },
      retry: "none",
      scope: "all",
   },
   skill_not_found: {
      status: 404,
      mcp: { advice: "internal" },
      retry: "none",
      scope: "all",
   },
   workflow_not_found: {
      retry: "none",
      scope: "all",
      status: 404,
      reason: (error) => error.reason,
      mcp: {
         // A refusal, not a fault: the message says which workflow is not served.
         advice: "fixed",
         suggestions: [
            "This is not transient: the package serves no such workflow until the package reloads with it fixed.",
            "Use a name from get_workflow's availableWorkflows, and read the package's warnings for why a declared workflow is refused.",
         ],
      },
   },
   skill_set_not_found: {
      retry: "none",
      scope: "all",
      status: 404,
      reason: (error) => error.reason,
      mcp: {
         // A refusal, not a fault: the message says which skill set or file is not served.
         advice: "fixed",
         suggestions: [
            "This is not transient: the package serves no such skill set or file until the package reloads with it fixed.",
            "Use a name from get_skill_set's availableSkillSets, and read the package's warnings for why a declared set is refused.",
         ],
      },
   },
   conflict: {
      status: 409,
      mcp: { advice: "internal" },
      retry: "none",
      scope: "all",
   },
   // A query-boundary denial is a deliberate 404. Its message reads the same
   // for a hidden name and a missing one, and names only what the caller sent
   // and what is published, so it is passed through as REST sends it.
   not_queryable: {
      retry: "none",
      scope: "all",
      status: 404,
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is not transient: the same query is refused the same way.",
            "Call get_context for this package and use the source names and model_path it returns, verbatim.",
         ],
      },
   },
   off_surface: {
      retry: "none",
      scope: "all",
      status: 404,
      mcp: {
         // Not `not_found`, which would drop this message and tell the agent
         // to check its spelling.
         advice: "fixed",
         suggestions: [
            "This is curation, not a typo: the name is real and the package does not publish it. Retrying with a different spelling will not help.",
            "To query what IS published, call get_context for this package and use the model_path it returns, verbatim.",
         ],
      },
      mcpSetup: "model",
   },
   query_compile: {
      retry: "none",
      scope: "all",
      status: 400,
      problems: (error) => error.problems.map(toQueryTextProblem),
      mcp: { advice: "malloy" },
   },
   malloy: {
      retry: "none",
      scope: "all",
      status: 400,
      mcp: { advice: "malloy" },
   },
   table_not_found: {
      retry: "none",
      scope: "all",
      status: 404,
      reason: "TABLE_NOT_FOUND",
      mcp: { advice: "internal" },
   },
   extract_origin_changed: {
      retry: "none",
      scope: "copy",
      status: 409,
      reason: "EXTRACT_ORIGIN_CHANGED",
      mcp: { advice: "internal" },
   },
   build_plan_unavailable: {
      retry: "other_replica",
      scope: "copy",
      status: 409,
      reason: "BUILD_PLAN_UNAVAILABLE",
      mcp: { advice: "internal" },
   },
   skill_sets_unavailable: {
      retry: "other_replica",
      scope: "copy",
      status: 409,
      reason: "SKILL_SETS_UNAVAILABLE",
      // No Retry-After: the walk's failure lasts until the package reloads.
      mcp: {
         advice: "fixed",
         suggestions: [
            "Fix the cause named above, then reload the package: its skill sets are read at load, so a retry before then fails the same way.",
         ],
      },
   },
   build_plan_refreshing: {
      retry: "same_target",
      scope: "copy",
      status: 503,
      reason: "BUILD_PLAN_REFRESHING",
      headers: (error) => ({ "Retry-After": String(error.retryAfterSeconds) }),
      // Transient: a connection edit's re-derivation is running. Retryable
      // advice, not "internal", so an agent waits and retries.
      mcp: {
         advice: "fixed",
         suggestions: [
            "Retry in a few seconds: the package's build plan is being made again (after a connection change, or for an extract its database could not answer for).",
         ],
      },
      mcpSetup: "package",
   },
   // This process's own state: its row is written once the environment is added.
   version_registry_unbound: {
      retry: "same_target",
      scope: "copy",
      status: 409,
      reason: "VERSION_REGISTRY_UNBOUND",
      mcp: {
         advice: "fixed",
         suggestions: [
            "Retry once the environment is added; if it persists, the server log says why its database row was not written.",
         ],
      },
      mcpSetup: "package",
   },
   // Otherwise reported as internal, and an agent retries it forever.
   connection_not_found: {
      ...NOT_FOUND,
      retry: "other_replica",
      scope: "copy",
   },
   storage_destination_not_found: {
      retry: "none",
      scope: "all",
      status: 404,
      mcp: { advice: "internal" },
   },
   storage_catalog_not_found: {
      status: 404,
      mcp: { advice: "internal" },
      retry: "none",
      scope: "all",
   },
   destination_not_found: {
      status: 422,
      mcp: { advice: "internal" },
      retry: "none",
      scope: "all",
   },
   container_not_found: {
      status: 422,
      mcp: { advice: "internal" },
      retry: "none",
      scope: "all",
   },
   connection_auth: {
      retry: "none",
      scope: "all",
      // The driver's text can name the user, the account or the host, so it
      // is logged and the answer says only what to fix. warn: a
      // misconfigured connection is the customer's to fix, not our fault.
      status: 424,
      message: GENERIC_AUTH_MESSAGE,
      reason: "CONNECTION_AUTH_FAILED",
      log: { summary: "Connection credentials rejected", level: "warn" },
      mcp: {
         advice: "fixed",
         message: (_error, { identifier }) =>
            `The database rejected the connection's credentials for ${identifier}. The query never ran.`,
         suggestions: [
            "The query and the model are fine. Do not rewrite them, and do not retry: it fails the same way until the credentials are fixed.",
            "Report that the connection's user, password, key or token needs updating.",
         ],
         log: "Connection credentials rejected",
      },
   },
   // The message names the connection, the field and the settings, never
   // the value, so it is the answer. warn: the operator's keys to fix.
   connection_secret_unreadable: {
      retry: "none",
      scope: "all",
      status: 424,
      reason: "CONNECTION_SECRET_UNREADABLE",
      log: { summary: "Connection secret unreadable", level: "warn" },
      mcp: {
         advice: "fixed",
         message: (error, { identifier }) =>
            `${error.message} The query for ${identifier} never ran.`,
         suggestions: [
            "The query and the model are fine. Do not rewrite them, and do not retry: it fails the same way until the server's store secrets key is fixed.",
            "Report that the server cannot decrypt this connection's stored secret: the operator sets the key it was encrypted with, or writes the connection's secret again.",
         ],
         log: "Connection secret unreadable",
      },
   },
   // The message is fixed and names the connection and the error class only; the retry and restart rule is on ConnectionSetupCrashedError.
   connection_setup_crashed: {
      retry: "none",
      scope: "all",
      status: 424,
      reason: "CONNECTION_SETUP_CRASHED",
      mcp: {
         advice: "fixed",
         suggestions: [
            "The query and the model are fine. Do not rewrite them, and do not retry: this connection's own setup crashes its database engine, so it fails the same way until the connection's configuration is fixed.",
            "A server restart reruns the same setup, so a restart helps only when the cause was outside the connection's configuration (a file the setup reads, say). Report that the connection's own setup (its attached databases, setup SQL, DuckLake attach, or a package's sandbox session setup) crashes DuckDB, so the operator can fix the connection; for a package's sandbox, reloading the package tries it again.",
         ],
      },
      mcpSetup: "resource",
   },
   storage_access_denied: {
      retry: "none",
      scope: "all",
      // The driver's text quotes the object's URL: logged in full, never
      // sent. warn: the storage credentials are the operator's to fix.
      status: 403,
      message: (error) => error.callerMessage,
      // Who fixes it: the operator's credentials, or the path the query reads.
      reason: (error) =>
         error.managed ? "STORAGE_ACCESS_DENIED" : "PATH_ACCESS_DENIED",
      log: { summary: "Storage access denied", level: "warn" },
      mcp: {
         advice: "fixed",
         message: (error) => error.callerMessage,
         suggestions: (error) => error.suggestions,
         log: "Storage access denied",
      },
   },
   stored_data_missing: {
      retry: "none",
      scope: "all",
      // The message names no path; the driver's text stays on `cause`.
      status: 409,
      reason: "STORED_DATA_MISSING",
      log: { summary: "Stored data file missing", level: "warn" },
      mcp: {
         advice: "fixed",
         suggestions: [
            "The query and the model are fine. Do not rewrite them, and do not retry: it fails the same way, on every replica, until the table is rebuilt.",
            "Report that a stored table's data is missing from its database's storage, so the operator rebuilds it (a materialization run).",
         ],
         log: "Stored data file missing",
      },
   },
   connection_failed: {
      retry: "same_target",
      scope: "all",
      // ConnectionError's 502 and logging, plus the reason that says the
      // database is down. The driver's text can name an internal host.
      status: 502,
      message: GENERIC_UNREACHABLE_MESSAGE,
      reason: "CONNECTION_FAILED",
      log: { summary: "Database unreachable", level: "warn" },
      mcp: {
         advice: "fixed",
         message: (_error, { identifier }) =>
            `The database connection for ${identifier} is down: the database could not be reached, so the query never ran.`,
         suggestions: [
            "The query and the model are fine. Do not rewrite them.",
            "Retry once. If it fails again, report that the database connection is down rather than changing the query.",
         ],
         log: "Database unreachable",
      },
   },
   // A login of this server's that outlasted sessions.waitMs: the database is
   // slow or unreachable, answered as connection_failed is, with the
   // server's own message, which names no host.
   session_login_timeout: {
      retry: "same_target",
      scope: "all",
      status: 502,
      message: (error) => error.message,
      reason: "CONNECTION_FAILED",
      log: { summary: "Database login did not finish in time", level: "warn" },
      mcp: {
         advice: "fixed",
         message: (error, { identifier }) =>
            `${error.message}, so the query for ${identifier} never ran: the database is slow to accept a login, or unreachable.`,
         suggestions: [
            "The query and the model are fine. Do not rewrite them.",
            "Retry once. If it fails again, report that the database is not accepting logins in time rather than changing the query.",
         ],
         log: "Database login did not finish in time",
      },
   },
   unconfigured_connection: {
      retry: "none",
      scope: "all",
      status: 424,
      reason: "CONNECTION_NOT_FOUND",
      message: (error) => error.callerMessage,
      mcp: {
         advice: "fixed",
         message: (error, { identifier }) =>
            `${error.callerMessage}. The model for ${identifier} uses a connection this environment does not have, so the query never ran.`,
         suggestions: [
            "The query is fine. Do not rewrite it, and do not retry: it fails the same way until the connection exists.",
            "Report that the environment is missing this connection; it was likely deleted or renamed.",
         ],
      },
   },
   unsupported_catalog_format: {
      status: 422,
      mcp: { advice: "internal" },
      retry: "none",
      scope: "all",
   },
   materialization_eligibility: {
      retry: "none",
      scope: "all",
      status: 422,
      reason: "MATERIALIZATION_REFUSED",
      refusalReason: (error) => error.reason,
      mcp: { advice: "internal" },
   },
   model_compilation: {
      retry: "none",
      scope: "all",
      status: 424,
      mcp: { advice: "malloy" },
      mcpSetup: "resource",
   },
   version_files_missing: {
      status: 424,
      mcp: { advice: "internal" },
      retry: "other_replica",
      scope: "copy",
   },
   package_manifest: {
      retry: "none",
      scope: "all",
      status: (error) => error.status,
      mcp: {
         // An unusable publisher.json: neither "retry" (internal) nor
         // "check your .malloy files" (Malloy) applies.
         advice: "fixed",
         suggestions: [
            "This is not transient. The package's publisher.json is invalid, so retrying fails the same way until the file is fixed.",
            "Fix the field the message names in publisher.json, then call reload_package.",
         ],
      },
      mcpSetup: "package",
   },
   connection: CONNECTION,
   connection_pool_exhausted: {
      ...CONNECTION,
      retry: "same_target",
      scope: (error: ConnectionPoolExhaustedError) =>
         error.pool?.cause === "breaker" ? "all" : "copy",
      status: 503,
      reason: "CONNECTION_POOL_EXHAUSTED",
      // The breaker's refusal names the cool-down left; the rest, 5 s.
      headers: (error: ConnectionPoolExhaustedError) => ({
         "Retry-After": String(error.retryAfterSeconds),
      }),
      mcp: {
         advice: "fixed",
         suggestions: [
            "Retry shortly; this clears as other queries on the connection finish.",
            "If it persists, run fewer queries at once on that connection, or ask the operator to raise the pool that is full: each connection's query and build pools are PUBLISHER_SESSIONS_QUERY_POOL_SIZE and PUBLISHER_SESSIONS_BUILD_POOL_SIZE (or the connection's own queryPoolSize and buildPoolSize), and PUBLISHER_SESSIONS_TOTAL caps the server.",
         ],
      },
   },
   // The query is fine and the server is the one short of room, so not a
   // 400. The memory limit is per instance and a package's queries share it,
   // so a retry can succeed once the others finish. No Retry-After all the
   // same: nothing says when, and a query that alone needs more never fits.
   query_resources_exhausted: {
      ...CONNECTION,
      retry: "same_target",
      scope: "copy",
      status: 503,
      reason: "QUERY_RESOURCES_EXHAUSTED",
      cause: (error: QueryResourcesExhaustedError) => error.exhaustion,
      log: {
         summary: "Query exceeded the database engine's memory",
         level: "warn",
      },
      mcp: {
         advice: "fixed",
         suggestions: (error: QueryResourcesExhaustedError) => [
            error.exhaustion === "spill_refused"
               ? "This is not a mistake in the query: it needed more memory than the server allows, and this package's sandboxed database engine may not spill to disk to make room."
               : "This is not a mistake in the query: the server's database engine ran out of memory for it.",
            "Narrow the query (fewer groups, a tighter filter), or ask the operator to raise the memory limit the message names (PUBLISHER_DUCKDB_MEMORY_LIMIT, or PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT for a stored table's reads). Retrying unchanged may fail the same way: it succeeds only if other queries were holding the memory.",
         ],
      },
   },
   // A 503 though a connection error: the fault is this pod's own and the
   // query never ran, so a router reruns it on another replica. No
   // Retry-After: under the default liveness probe nothing clears it here.
   duckdb_instance_unrecoverable: {
      ...CONNECTION,
      retry: "other_replica",
      scope: "copy",
      status: 503,
      reason: "CONNECTION_UNRECOVERABLE",
      mcp: {
         advice: "fixed",
         suggestions: [
            "Do not rewrite the query or retry it in a loop: this server is not reopening this connection's database now, and a restart or a redeploy clears that.",
            "Other connections on this server are unaffected. A server supervised on /health/liveness?strict=true restarts on its own; a local or npx server must be restarted by hand, so ask the user to restart it.",
         ],
      },
      mcpSetup: "resource",
   },
   // The whole process is down: liveness fails, so a supervised server restarts.
   store_unrecoverable: {
      ...CONNECTION,
      retry: "other_replica",
      scope: "copy",
      status: 503,
      reason: "STORE_UNRECOVERABLE",
      headers: (error) => ({ "Retry-After": String(error.retryAfterSeconds) }),
      mcp: {
         advice: "fixed",
         suggestions: [
            "Retry in a minute: this server's own database could not be reopened, and a supervised server restarts on its own.",
            "A local or npx server must be restarted by hand, so ask the user to restart it.",
         ],
      },
      mcpSetup: "resource",
   },
   result_truncated: {
      ...CONNECTION,
      retry: "none",
      scope: "all",
      reason: "RESULT_TRUNCATED",
      log: { summary: "Database result truncated", level: "warn" },
      mcp: {
         advice: "fixed",
         suggestions: [
            NOT_TRANSIENT_CHANGE_QUERY,
            "Shrink the answer so it fits in one results page of about 10 MB: select fewer columns, aggregate, or add a LIMIT.",
         ],
      },
   },
   result_shape: {
      ...CONNECTION,
      retry: "none",
      scope: "all",
      reason: "RESULT_SHAPE_MISMATCH",
      log: {
         summary: "Database result does not fit its schema",
         level: "error",
      },
      mcp: { advice: "internal" },
   },
   materialization_not_found: {
      status: 404,
      mcp: { advice: "internal" },
      retry: "none",
      scope: "all",
   },
   fence_stale: {
      retry: "none",
      scope: "all",
      // Not 409: a host retries a conflict, and a stale fence fails the
      // same way until the host sends its current epoch.
      status: 422,
      reason: "FENCE_STALE",
      mcp: { advice: "internal" },
   },
   materialization_conflict: {
      retry: (error) => (error.clears ? "same_target" : "none"),
      scope: "all",
      status: 409,
      reason: "MATERIALIZATION_CONFLICT",
      active: (error) => error.active,
      mcp: { advice: "internal" },
   },
   materialized_table_drop_refused: {
      retry: "none",
      scope: "all",
      status: 409,
      reason: (error) => error.reason,
      heldBy: (error) => error.heldBy,
      mcp: { advice: "internal" },
   },
   destination_in_use: {
      retry: "none",
      scope: "all",
      status: 409,
      reason: "DESTINATION_IN_USE",
      affectedVersions: (error) => error.affectedVersions,
      mcp: { advice: "internal" },
   },
   index_source_unbuilt: {
      retry: (error) =>
         error.unbuiltReason === "building" ||
         error.unbuiltReason === "awaiting_build"
            ? "same_target"
            : "none",
      scope: "all",
      status: 409,
      reason: "INDEX_SOURCE_UNBUILT",
      unbuiltReason: (error) => error.unbuiltReason,
      // Deferred, not broken: the source's table is not ready. Advice that
      // says so, not "internal", so an agent neither rewrites the query nor
      // reports a server fault.
      mcp: {
         advice: "fixed",
         suggestions: (error) => [
            "The query is fine. Do not rewrite it: this source answers index queries only from its stored table, which is not ready.",
            error.unbuiltReason === "refused"
               ? "The package's build plan refuses to build that table (its refusedSources says why), so a retry fails the same way until the package or the server's settings change."
               : "Retry once the source's table is built.",
         ],
      },
   },
   source_refused: {
      retry: (error) =>
         (error.finding.code === "load-table-unbuilt" && !error.neverBuilt) ||
         error.finding.code === "load-check-incomplete"
            ? "same_target"
            : "none",
      scope: "all",
      status: 409,
      reason: "SOURCE_REFUSED",
      finding: (error) => error.finding,
      extract: (error) => error.extract,
      // Raised as a query runs, never while its model is set up.
      mcpSetup: "resource",
      mcp: {
         advice: "fixed",
         // An extract answers only from its own table. Otherwise by the
         // finding's code: a stored table past its bound, never built, or
         // withdrawn is a build's to fix, not an input's.
         suggestions: (error) => {
            if (error.extract) {
               return [
                  "The query is fine. Do not rewrite it, and do not query another source in its place: this source reads an extract, which is answered only from its own table, never live.",
                  error.finding.code === "load-table-unbuilt"
                     ? "Retry once the extract is built."
                     : error.finding.code === "load-table-expired"
                       ? "The extract's bound build is past its freshness bound. It answers again once a newer build of the extract is bound; a retry before that fails the same way."
                       : "The extract was refused when the package loaded; the message says why, and it answers once the package or its origin is fixed.",
               ];
            }
            if (error.finding.code === "load-check-incomplete") {
               return [
                  "The query is fine. Do not rewrite it: a file this source reads has not been checked since the version was loaded.",
                  "Retry in a few seconds: Publisher checks it in the background, and again until it can. The rest of the package still answers.",
               ];
            }
            if (error.finding.code === "load-sql-refused") {
               return [
                  "The query is fine. Do not rewrite it, and do not retry it: DuckDB refuses the SQL the model itself holds in `.sql()`.",
                  "The package's author changes that SQL and publishes a new version. The rest of the package still answers.",
               ];
            }
            if (error.neverBuilt) {
               return [
                  "The query is fine. Do not rewrite it, do not retry it, and do not query another source in its place: a source it reads is to be answered only from a stored table, and that table can never be built as its model is written.",
                  'The package\'s author changes what the message names, or sets freshness.fallback="live" on the source, and publishes a new version. The rest of the package still answers.',
               ];
            }
            const builtTable = STORED_TABLE_SUGGESTIONS[error.finding.code];
            return builtTable
               ? [
                    `The query is fine. Do not rewrite it, and do not query another source in its place: ${builtTable}, and its freshness.fallback refuses a live answer.`,
                    "It answers again once a build of the table is bound. The rest of the package still answers.",
                 ]
               : [
                    "The query is fine. Do not rewrite it: a table this source reads no longer matches what the published version was built against, so the source is refused whole, with everything that depends on it.",
                    'It answers again once the table is restored and the version\'s inputs are checked again (`POST …/versions/{v}/checks` with `{"mode":"refused"}`), with no republish; or republish the package to adopt the change. The rest of the package still answers.',
                 ];
         },
      },
   },
   inputs_refused: {
      retry: "none",
      scope: "all",
      status: 424,
      reason: "INPUTS_REFUSED",
      inputFindings: (error) => [...error.findings],
      mcp: {
         advice: "fixed",
         suggestions: (error) =>
            error.wording?.suggestions ?? [
               "The package text compiles; the tables it reads do not match what it needs. The findings say which.",
               "Fix those tables, or publish without strict to accept the version with those sources refused.",
            ],
      },
   },
   inputs_generation_stale: {
      retry: "none",
      scope: "all",
      status: 409,
      reason: "INPUTS_GENERATION_STALE",
      appliedGeneration: (error) => error.appliedGeneration,
      // Raised by a host's route, never while a model is set up.
      mcpSetup: "resource",
      mcp: {
         advice: "fixed",
         suggestions: [
            "This is a host's write, not a query: the version has applied a newer binding record. Send the record as it now stands, with a newer generation.",
         ],
      },
   },
   model_refused: {
      retry: "none",
      scope: "all",
      status: 409,
      reason: "MODEL_REFUSED",
      finding: (error) => error.finding,
      // Raised as a query runs, never while its model is set up.
      mcpSetup: "resource",
      mcp: {
         advice: "fixed",
         suggestions: [
            "The query is fine. Do not rewrite it: this model file of the published version did not compile when the version loaded, or a file it imports did not, so the file is refused. The finding says which file and why.",
            "Query another model of the package: the rest of the version still answers. The file answers once a version that compiles is published.",
         ],
      },
   },
   version_load_refused: {
      retry: "none",
      scope: "all",
      status: 422,
      reason: "VERSION_LOAD_REFUSED",
      inputFindings: (error) => [...error.findings],
      // Raised as a cold query loads the version: the package's to fix.
      mcpSetup: "package",
      mcp: {
         advice: "fixed",
         suggestions: [
            "The version's index.malloy, which decides what it publishes, did not compile when it loaded, so nothing of the version serves. The findings say why.",
            "Publish a version whose index.malloy compiles.",
         ],
      },
   },
   invalid_state_transition: {
      status: 409,
      mcp: { advice: "internal" },
      retry: "none",
      scope: "all",
   },
   write_conflict: {
      retry: "none",
      scope: "all",
      status: 409,
      reason: (error) => error.reason,
      mcp: { advice: "internal" },
   },
   installed_from_location: {
      retry: "none",
      scope: "all",
      status: 409,
      reason: "PACKAGE_INSTALLED_FROM_LOCATION",
      mcp: {
         // Not transient, and not the model's fault: the message names where
         // the change belongs.
         advice: "fixed",
         suggestions: [
            "This is not transient: retrying fails the same way while the package is installed from a location.",
            "Make the change in the package's source at that location and reload the package, or publish it as a version.",
         ],
      },
   },
   write_rollback_failed: {
      status: 500,
      mcp: { advice: "internal" },
      retry: "none",
      scope: "copy",
   },
   // Answered with its message, which names only connections; each failure
   // was logged where it happened, so it is not logged again here.
   connection_save: {
      status: 500,
      mcp: { advice: "internal" },
      retry: "none",
      scope: "copy",
   },
   // Logged once, where the rollback happened, with the cause.
   write_rolled_back: {
      status: 500,
      mcp: { advice: "internal" },
      retry: "none",
      scope: "all",
   },
   // Logged where the bind failed, with its cause.
   manifest_bind_failed: {
      retry: (error) => (error.problem !== undefined ? "none" : "same_target"),
      scope: (error) =>
         error.problem !== undefined || error.transient ? "all" : "copy",
      status: (error) =>
         error.problem === "invalid"
            ? 422
            : error.problem === "not_found" || error.fetchFailure === "refused"
              ? 400
              : error.fetchFailure === "unreachable" || error.transient
                ? 503
                : 500,
      reason: "MANIFEST_UNAVAILABLE",
      // A transient failure's 503 says when to send it again: the database
      // retries back off from 2 s, so sooner only meets it still busy.
      headers: (error) =>
         error.transient || error.fetchFailure === "unreachable"
            ? { "Retry-After": "5" }
            : undefined,
      // Never raised on an MCP path; internal, so a path in it is redacted.
      mcp: { advice: "internal" },
   },
   // A part of the server is unavailable, not out of room: no limit to
   // raise, and no Retry-After, since how long it lasts is not known.
   service_unavailable: {
      retry: "same_target",
      scope: "copy",
      status: 503,
      reason: "UNAVAILABLE",
      mcp: {
         advice: "fixed",
         suggestions: [
            "The request is fine: a part of this server is unavailable for now, and the message says which.",
            "Retry shortly. If it persists, the operator should check the server's log.",
         ],
      },
      mcpSetup: "resource",
   },
   admission_refused: BACK_PRESSURE,
   // A 503 like the others, but the room that ran out is the connection's:
   // this server's session cap for it (CONNECTION_POOL_EXHAUSTED), or the
   // database's own (DATABASE_BUSY). Its message names the connection and the
   // database's own words.
   database_busy: {
      retry: "same_target",
      scope: (error) => (error.sessionCapReached ? "copy" : "all"),
      status: 503,
      reason: (error) =>
         error.sessionCapReached
            ? "CONNECTION_POOL_EXHAUSTED"
            : "DATABASE_BUSY",
      headers: () => ADMISSION_RETRY_AFTER,
      mcp: {
         advice: "fixed",
         suggestions: [
            "Retry in a minute or two: the package's database was busy, and the package itself may be fine.",
            "If this persists, reduce the load on that connection. When the message says this server opened all the sessions it may, the connection's pools are PUBLISHER_SESSIONS_QUERY_POOL_SIZE and PUBLISHER_SESSIONS_BUILD_POOL_SIZE (or its own queryPoolSize and buildPoolSize), within PUBLISHER_SESSIONS_TOTAL: raise the one that binds.",
         ],
      },
      mcpSetup: "resource",
   },
   duckdb_instance_replacing: {
      retry: "same_target",
      scope: "copy",
      status: 503,
      reason: "CONNECTION_REPLACING",
      headers: (error) => ({ "Retry-After": String(error.retryAfterSeconds) }),
      mcp: {
         advice: "fixed",
         suggestions: [
            "Retry in a few seconds. The query itself is fine: the connection's DuckDB instance is being replaced after an internal error.",
         ],
      },
      mcpSetup: "resource",
   },
   input_check_pending: {
      retry: "same_target",
      scope: "copy",
      status: 503,
      reason: "INPUT_CHECK_PENDING",
      headers: (error) => ({ "Retry-After": String(error.retryAfterSeconds) }),
      mcp: {
         advice: "fixed",
         suggestions: [
            "Retry the same query in a few seconds: a check of what the source reads is under way, and nothing is known to be wrong with the source.",
            "If it repeats, the check cannot reach the source's database: ask the operator to look at its connection.",
         ],
      },
   },
   server_starting: {
      retry: "same_target",
      scope: "copy",
      status: 503,
      reason: "SERVER_STARTING",
      headers: (error) => ({ "Retry-After": String(error.retryAfterSeconds) }),
      mcp: {
         advice: "fixed",
         suggestions: [
            "Retry in a few seconds: the server is still starting, and nothing is known to be wrong with the request.",
            "get_status answers while the server starts, and its `startup` says how many versions are done.",
         ],
      },
   },
   stored_table_unavailable: {
      retry: "same_target",
      scope: "all",
      status: 503,
      reason: "STORED_TABLE_UNAVAILABLE",
      headers: (error) => ({ "Retry-After": String(error.retryAfterSeconds) }),
      mcp: {
         advice: "fixed",
         suggestions: [
            "The query is fine, and changing it does not help: a stored table that it reads must be rebuilt first. Tell the user which one, where the message names its source.",
            "Retry the same query after the rebuild.",
         ],
      },
   },
   package_manifest_unavailable: {
      retry: "other_replica",
      scope: "copy",
      status: 503,
      reason: "PACKAGE_MANIFEST_UNAVAILABLE",
      headers: (error) => ({ "Retry-After": String(error.retryAfterSeconds) }),
      mcp: {
         advice: "fixed",
         suggestions: [
            "The query is fine, and changing it does not help: this server cannot read the list of the package's stored tables now.",
            "Retry the same query in a minute. If it repeats, ask the operator to look at the package's manifest location.",
         ],
      },
   },
   duckdb_stream_stalled: {
      retry: "same_target",
      scope: "copy",
      status: 503,
      reason: "DUCKDB_STREAM_STALLED",
      headers: (error) => ({ "Retry-After": String(error.retryAfterSeconds) }),
      mcp: {
         advice: "fixed",
         suggestions: [
            "Retry the same query: DuckDB stopped returning rows mid-stream, so the statement was interrupted and its connection serves the next one.",
            "If it repeats, a slow read (a selective scan of a large remote table) is outlasting duckdb.streamStallTimeoutMs: ask the operator to raise PUBLISHER_DUCKDB_STREAM_STALL_TIMEOUT_MS, or set it to 0 to turn the watchdog off.",
         ],
      },
   },
   // The same state and the same client action as an instance being replaced: retry.
   ducklake_catalog_unavailable: {
      retry: "same_target",
      scope: "copy",
      status: 503,
      reason: "CONNECTION_REPLACING",
      headers: (error) => ({ "Retry-After": String(error.retryAfterSeconds) }),
      mcp: {
         advice: "fixed",
         suggestions: [
            "Retry in a few seconds. The query itself is fine: the connection's DuckLake catalog is not attached on its DuckDB instance, and the next lookup opens a fresh one.",
         ],
      },
      mcpSetup: "resource",
   },
   // The destination's refusal, not this copy's.
   extract_catalog_unreadable: {
      retry: "same_target",
      scope: "all",
      status: 503,
      reason: "EXTRACT_CATALOG_UNREADABLE",
      headers: (error) => ({ "Retry-After": String(error.retryAfterSeconds) }),
      mcp: {
         advice: "fixed",
         suggestions: [
            "Retry in a few seconds. The query itself is fine: the extract's destination catalog could not be read on this server just now.",
         ],
      },
      mcpSetup: "resource",
   },
   contract_required: {
      retry: "other_replica",
      scope: "copy",
      status: 424,
      reason: "CONTRACT_REQUIRED",
      mcp: {
         advice: "fixed",
         suggestions: [
            "Do not retry, and do not rewrite the query: it fails the same way here until the version's host names its contract. Report it to the operator.",
         ],
      },
   },
   // Each server answers for its own copy.
   contract_unavailable: {
      retry: "same_target",
      scope: "copy",
      status: 503,
      reason: "CONTRACT_UNAVAILABLE",
      detail: (error) => ({ reason: error.why }),
      headers: (error) => ({ "Retry-After": String(error.retryAfterSeconds) }),
      mcp: {
         advice: "fixed",
         suggestions: [
            "Retry in a few seconds. The request itself is fine: this server could not read what the version is checked against just now.",
         ],
      },
      mcpSetup: "resource",
   },
   extract_declarations_unreadable: {
      retry: "other_replica",
      scope: "copy",
      status: 503,
      reason: "EXTRACT_DECLARATIONS_UNREADABLE",
      mcp: {
         advice: "fixed",
         suggestions: [
            "Do not retry: this fails the same way until the package reloads. The package's #(extract) declarations could not be read; fix the models that failed to load and reload the package.",
         ],
      },
      mcpSetup: "resource",
   },
   package_admission_refused: BACK_PRESSURE,
   dry_run_capacity: BACK_PRESSURE,
   payload_too_large: TOO_LARGE,
   response_unserializable: {
      ...TOO_LARGE,
      mcp: {
         // Not TOO_LARGE's "raise the cap", which cannot help a response
         // that will not serialize at any cap.
         advice: "fixed",
         suggestions: [
            NOT_TRANSIENT_CHANGE_QUERY,
            "Raising the byte cap will not help, because the response cannot be serialized at any cap. Shrink it instead: project fewer columns, add a LIMIT, or filter out the wide values.",
         ],
      },
   },
   archive_too_large: {
      ...TOO_LARGE,
      mcp: {
         // Not TOO_LARGE's "raise the cap": an archive's limits are fixed.
         advice: "fixed",
         suggestions: [
            "This is not transient, and the limit is fixed: no setting changes it, so send less (the message names the limit).",
         ],
      },
   },
   query_timeout: {
      retry: "none",
      scope: "all",
      status: 504,
      mcp: TOO_LARGE.mcp,
   },
   // Client Closed Request: the caller left, so nobody reads this answer.
   query_cancelled: {
      status: 499,
      retry: "none",
      scope: "all",
      mcp: { advice: "internal" },
   },
   // A 504 like a query timeout, with no Retry-After: the same load meets the
   // same bound. Its message is composed here and names the phase and the
   // setting, so it is answered as it is.
   // The deadline (timeoutMs) counts waiting, which a later retry may not
   // meet; a compile past twice jobTimeoutMs is the package's own length,
   // which every copy meets. No Retry-After: the row has sent none.
   package_load_timeout: {
      retry: (error) =>
         error.setting === "packageLoad.timeoutMs" ? "same_target" : "none",
      scope: (error) =>
         error.setting === "packageLoad.timeoutMs" ? "copy" : "all",
      status: 504,
      reason: "PACKAGE_LOAD_TIMEOUT",
      mcp: {
         advice: "fixed",
         suggestions: (error) => [
            error.retained
               ? "The package serves what it served before, but what the message says the request recorded stays recorded."
               : "Nothing was committed: a package that was serving keeps serving what it served before the load.",
            error.setting === "packageLoad.timeoutMs"
               ? "Do not retry at once in a loop: the same load usually meets the same bound. A retry later can succeed when the time went to waiting (another operation holding the package, a slow database); otherwise ask the operator to raise the setting the message names."
               : "Do not retry: the package's compile itself ran past the bound, so the same load meets it again on any server. Ask the operator to raise the setting the message names.",
         ],
      },
      mcpSetup: "resource",
   },
   // A feature the server does not have (e.g. `versionId`) is not an
   // internal failure; the OpenAPI spec documents 501 on those routes.
   body_parser: {
      retry: "none",
      scope: "all",
      status: (error) => bodyParserClientStatus(error)!,
      mcp: { advice: "internal" },
   },
   filesystem_access: {
      // A failed rollback left this copy's package in doubt: an operator
      // settles it, as write_rollback_failed's row says.
      retry: (error) =>
         error instanceof WriteRollbackFailedError ? "none" : "other_replica",
      scope: "copy",
      status: 500,
      message: filesystemAccessMessage,
      log: filesystemAccessLog,
      mcp: { advice: "internal" },
   },
   // No specific answer: a generalized 500, its detail only logged.
   chained_upstream_missing: UNHANDLED,
   chained_shape_not_carried: UNHANDLED,
   contract_capture_failed: UNHANDLED,
   cut_swap_unsettled: UNHANDLED,
   schema_incompatible: UNHANDLED,
   definition_changed: UNHANDLED,
   upstream_connection_unproven: UNHANDLED,
   publisher_config: UNHANDLED,
   write_verify: UNHANDLED,
   unknown: UNHANDLED,
};

/** The table row `error` answers from. */
export function errorMapping(error: unknown): ErrorMapping<Error> {
   // The row is typed for its kind; errorKind guarantees `error` is of it.
   return ERROR_TABLE[errorKind(error)] as ErrorMapping<Error>;
}

/** The `reason` an error's HTTP body carries, which MCP errors carry too. */
export function errorReason(error: unknown): ErrorReason | undefined {
   return resolve(errorMapping(error).reason, error as Error);
}

/** The `retry` an error's HTTP body carries, which MCP errors carry too. */
export function errorRetry(error: unknown): ErrorRetry {
   return resolve(errorMapping(error).retry, error as Error);
}

/** The `scope` an error's HTTP body carries, which MCP errors carry too. */
export function errorScope(error: unknown): ErrorScope {
   return resolve(errorMapping(error).scope, error as Error);
}
