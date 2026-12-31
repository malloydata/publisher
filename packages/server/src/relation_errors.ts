// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a warehouse's error says of a relation: that it is not there, or that
 * the read is not permitted. One classifier for every site that asks, so the
 * dialects' spellings never drift apart between them.
 */

/** `err`'s message; this module imports nothing, so any layer may use it. */
function errMessage(err: unknown): string {
   return err instanceof Error ? err.message : String(err);
}

/**
 * Whether a statement failed because the table it names does not exist.
 * Liberal by design: it also matches a missing schema or catalog, and
 * Snowflake's "does not exist or not authorized". A build's swap reads it as
 * "nothing there" only where being wrong makes a later rename fail, never a
 * table be dropped. The binding check, which refuses on what it reads, uses
 * the strict {@link isTableAbsent} instead.
 */
export function isTableNotFound(err: unknown): boolean {
   const code = (err as { code?: unknown } | null)?.code;
   // Postgres's undefined_table; MySQL's ER_NO_SUCH_TABLE.
   if (code === "42P01" || code === "ER_NO_SUCH_TABLE" || code === 1146) {
      return true;
   }
   return /does not exist|doesn't exist|not found|cannot be found|no such table|invalid object name|TABLE_OR_VIEW_NOT_FOUND/i.test(
      errMessage(err),
   );
}

/**
 * Whether a DuckDB describe failed because the relation it names does not
 * exist ("Catalog Error: Table with name t does not exist!"). Narrow on
 * purpose: unlike {@link isTableNotFound} it never reads "not found", so an
 * extension that failed to load or an HTTP "(Not Found)" from a remote file
 * stays a failed read, retried, never a table that is gone.
 */
export function isDuckDBRelationMissing(err: unknown): boolean {
   return /\bdoes not exist\b/i.test(errMessage(err));
}

/**
 * Whether a failed read of one table says that table, and only that table,
 * is not there: the binding check's `load-table-missing` (docs/inputs.md,
 * §4). Strict by design, since a refusal it starts sticks until a re-check:
 * an error that names a schema, dataset, database or catalog, a permission
 * or "not authorized" form (Snowflake's "does not exist or not authorized"
 * at any level, which a revoked shared role answers too), a credential,
 * extension, download or HTTP failure, or a failure of the connection as a
 * whole ({@link isConnectionLevelFailure}) says nothing of the table and is
 * false. What is left is each dialect's own missing-table form; DuckDB's is
 * {@link isDuckDBRelationMissing}, which never reads "not found".
 */
export function isTableAbsent(message: string): boolean {
   if (isConnectionLevelFailure(message)) return false;
   if (NOT_ONE_TABLE.some((re) => re.test(message))) return false;
   // The words below are read only outside the relation's own name, so a
   // table named `user_credentials` or `downloads` still refuses.
   const outside = withoutRelationNames(message);
   if (NOT_ONE_TABLE_WORDS.some((re) => re.test(outside))) return false;
   return (
      isDuckDBRelationMissing(message) ||
      isPostgresSchemaUnread(message) ||
      TABLE_ABSENT.some((re) => re.test(message))
   );
}

/**
 * `message` with every relation name it quotes or qualifies taken out:
 * quoted text ('…', "…", `…`), a qualified name (`a.b`, BigQuery's
 * `p:d.t`), and the bare name after DuckDB's "with name", BigQuery's
 * "Table", SQLite's "no such table:" and a schema read's "Error fetching
 * schema for". A URL is not a name: {@link NOT_ONE_TABLE} reads its scheme
 * in the whole message first.
 */
function withoutRelationNames(message: string): string {
   return message
      .replace(/'[^']*'|"[^"]*"|`[^`]*`/g, " ")
      .replace(/\bwith name\s+\S+/gi, " ")
      .replace(
         /\b(Table|no such table:|Error fetching schema for)\s+\S+/gi,
         " ",
      )
      .replace(/[\w$-]+(?:[.:][\w$-]+)+/g, " ");
}

/**
 * Whether `message` is DuckDB 2.0's answer to a three-part name whose catalog
 * is not attached: `Catalog Error: Table with name "c.s.t" does not exist
 * because schema "c.s" does not exist.` A schema missing from an attached
 * catalog is named alone (`schema "s"`), so a dotted schema says its catalog
 * is the part missing. DuckDB 1.x worded it `Binder Error: Catalog "c" does
 * not exist!`. A two-part name (`c.t`) cannot tell a catalog from a schema in
 * either version.
 */
export function isDuckDBCatalogMissing(message: string): boolean {
   return /does not exist because schema "[^"]+\.[^"]+" does not exist/.test(
      message,
   );
}

/** A permission denied, at any level. */
const PERMISSION_DENIED =
   /permission denied|access denied|insufficient privileges|command denied|permission was denied|PERMISSION_DENIED|INSUFFICIENT_PERMISSIONS|does not have (\w+ )?permission/i;

/**
 * A container of tables gone: BigQuery's dataset or project, DuckDB's schema
 * or catalog, Postgres's schema, Trino's schema or catalog, MySQL's and SQL
 * Server's database, Databricks's schema or catalog.
 */
const CONTAINER_GONE: readonly RegExp[] = [
   /Not found: (Dataset|Project)\b/i,
   /\b(Schema|Catalog) with name\b/i,
   /\bbecause (schema|catalog) "[^"]*" does not exist/i,
   /\bschema "[^"]*" does not exist/i,
   /\b(Schema|Catalog|Database) '[^']*' (does not exist|not found|cannot be found)/i,
   /\bUnknown database\b/i,
   /\b(SCHEMA_NOT_FOUND|CATALOG_NOT_FOUND|NO_SUCH_CATALOG_EXCEPTION|NO_SUCH_SCHEMA)\b/,
];

/**
 * Whether a statement failed because the dataset, schema, database or
 * catalog it names is gone, so no table in it is there either. Definitive
 * only: a permission or "not authorized" form (Snowflake answers a missing
 * object and a revoked grant alike), a credential, extension, download or
 * HTTP failure, a failure of the connection as a whole, BigQuery's location
 * mismatch and DuckDB's missing catalog (an attach) are false, and retried.
 */
export function isContainerGone(err: unknown): boolean {
   const message = errMessage(err);
   if (isConnectionLevelFailure(message)) return false;
   if (/not authori[sz]ed/i.test(message)) return false;
   if (PERMISSION_DENIED.test(message)) return false;
   if (NOT_ONE_TABLE_WORDS.some((re) => re.test(withoutRelationNames(message))))
      return false;
   // BigQuery's job run in another location than the dataset's answers
   // "… was not found in location X": the dataset may well be there.
   if (/\bnot found in location\b/i.test(message)) return false;
   // DuckDB's missing catalog is an attach that did not happen (or failed),
   // not a database that is gone.
   if (/\bCatalog with name\b/i.test(message)) return false;
   if (isDuckDBCatalogMissing(message)) return false;
   return CONTAINER_GONE.some((re) => re.test(message));
}

/**
 * Whether a failed read is the database's own answer that what it names does
 * not exist: a table, or the schema or database that holds it. Some databases
 * say so of a table that the login may not see, too. A right denied is not
 * that answer, nor is a login refused, a failure of the server for now, or
 * anything not understood: nothing is then known of the table.
 *
 * For a `sql` text it is also true where the text itself no longer holds: a
 * column it uses is gone or has another type.
 *
 * One such answer proves little, since a table that is being replaced reads
 * as gone for a moment: ask again before believing it (`ConnectionChecks`).
 */
export function isGone(message: string, read: "table" | "sql"): boolean {
   if (isConnectionLevelFailure(message) || isNotOfTheObject(message)) {
      return false;
   }
   if (PERMISSION_DENIED.test(message)) return false;
   return (
      isTableAbsent(message) ||
      isContainerGone(message) ||
      ABSENT_OR_DENIED.test(message) ||
      (read === "sql" &&
         (isMissingRelation(message) ||
            isTypeRejection(message) ||
            isDuckDBSqlRefused(message, true)))
   );
}

/** Snowflake's one answer for a missing object and one the login has no right to. */
const ABSENT_OR_DENIED = /does not exist or not authorized/i;

/** Whether the database, in `message`, denies the login a table, or may be hiding it from the login. */
export function isMaybeHidden(message: string): boolean {
   return (
      isAccessDenied(message) ||
      isPostgresSchemaUnread(message) ||
      ABSENT_OR_DENIED.test(message)
   );
}

/**
 * Whether `err` is the database denying the login a right to what a statement
 * reads, told by the driver's own code where it keeps one, else by the words
 * (the MySQL and Trino drivers keep only those). Not a login refused, nor a
 * right to run any statement at all.
 */
export function isAccessDenied(err: unknown): boolean {
   const message = errMessage(err);
   if (isConnectionLevelFailure(message) || isNotOfTheObject(message)) {
      return false;
   }
   const e = err as {
      code?: unknown;
      sqlState?: unknown;
      number?: unknown;
      errors?: unknown;
   } | null;
   // BigQuery answers 403 to a quota spent as well: its reason tells.
   if (Array.isArray(e?.errors) && e.errors.length > 0) {
      return e.errors.some((x) => x?.reason === "accessDenied");
   }
   // SQL Server: an object, a column, a database.
   if (typeof e?.number === "number") return [229, 230, 916].includes(e.number);
   // Postgres has its SQLSTATE in `code`; Snowflake, whose `code` is a
   // number of its own, in `sqlState`.
   const state = e?.sqlState ?? e?.code;
   if (typeof state === "string" && /^[0-9A-Z]{5}$/.test(state)) {
      return state === "42501";
   }
   return PERMISSION_DENIED.test(message);
}

/**
 * Whether `message` is of something a statement needs besides what it reads:
 * the right to act as another account or to run any statement, the compute,
 * or the location a job runs in.
 */
function isNotOfTheObject(message: string): boolean {
   return (
      NOT_THE_OBJECT.some((re) => re.test(message)) ||
      // Outside a name: a schema may be called `warehouse`.
      /\bwarehouse\b/i.test(withoutRelationNames(message))
   );
}

const NOT_THE_OBJECT: readonly RegExp[] = [
   // BigQuery: running a job, impersonating an account, another location.
   /\bbigquery\.jobs\./i,
   /\biam\.serviceAccounts\./i,
   /\bnot found in location\b/i,
   // Google's own and Trino's.
   /\bimpersonate\b/i,
   /\bcannot become user\b/i,
   /\bCannot execute query\b/i,
   // Snowflake, of a warehouse among others.
   /\bObject does not exist, or operation cannot be performed\b/i,
];

/** Failures that say nothing of one table, whatever else they say. */
const NOT_ONE_TABLE: readonly RegExp[] = [
   // Snowflake answers a missing object and a revoked grant alike, at the
   // table, schema and database level.
   /not authori[sz]ed/i,
   // A permission denied, at any level (a shared role's revoke).
   PERMISSION_DENIED,
   // A container of tables gone, not the table.
   ...CONTAINER_GONE,
   // Not a table at all: a column, or a function a `.sql()` calls.
   /\bcolumn "[^"]*" does not exist/i,
   /\bfunction .+ does not exist/i,
   /\b(Scalar |Table |Aggregate |Pragma )?Function with name\b/i,
   // A remote file's URL, whose scheme no relation name holds.
   /\b(s3a?|gs|gcs|az|azure|abfss?|r2|hf|https?):\/\//i,
];

/**
 * Words that say the failure is not one table's: a credential, an
 * extension, a download, an attach (a DuckLake catalog), an HTTP answer, a
 * refusal. Read outside the relation's name ({@link withoutRelationNames}).
 */
const NOT_ONE_TABLE_WORDS: readonly RegExp[] = [
   /credential/i,
   /\bextension\b/i,
   /\bdownload/i,
   /\b(attach|DuckLake)\b/i,
   /\bHTTP\b/i,
   /\b(unauthori[sz]ed|forbidden)\b/i,
];

/** Each dialect's own form of one table not being there. */
const TABLE_ABSENT: readonly RegExp[] = [
   // MySQL ("Table 'db.t' doesn't exist"), SQLite.
   /\bdoesn't exist\b/i,
   /\bno such table\b/i,
   // BigQuery.
   /\bNot found: Table\b/i,
   // SQL Server: the server's error 208, and db-sqlserver's rewording of it
   // ("Table dbo.t not found").
   /\bInvalid object name\b/i,
   /^(?:.*:\s*)?Table \S+ not found\.?$/im,
   // Databricks.
   /\bTABLE_OR_VIEW_NOT_FOUND\b/,
   // A local file a DuckDB table path names (a remote one is excluded above).
   /\bNo files found that match the pattern\b|\bNo such file or directory\b/i,
];

/**
 * Whether `message` is db-postgres's schema read finding no columns
 * (`Unable to read schema.`, thrown when `information_schema` returns no
 * rows). Postgres lists there only the tables the connection may read, so a
 * missing table and a missing grant answer alike and cannot be told apart.
 */
export function isPostgresSchemaUnread(message: string): boolean {
   return /\bUnable to read schema\.?$/.test(message.trim());
}

/**
 * Whether `message` is a failure of the connection as a whole, which says
 * nothing of any one table: its login refused (MySQL's "Access denied for
 * user 'u'@'h'", Postgres's "password authentication failed" and
 * `role "u" does not exist`, SQL Server's "Login failed for user",
 * Snowflake's "Incorrect username or password"), its database gone or its
 * CONNECT revoked (Postgres's `database "x" does not exist` and "permission
 * denied for database x"), its role, database or warehouse not there or not
 * granted (Snowflake's "Role 'R' specified in the connect string does not
 * exist or not authorized." and "The requested database|warehouse does not
 * exist or not authorized.", anchored so a table's "Table 'T' does not exist
 * or not authorized." still refuses), or its SQL warehouse not usable
 * (Databricks's PERMISSION_DENIED for CAN_USE on a warehouse).
 */
function isConnectionLevelFailure(message: string): boolean {
   return CONNECTION_LEVEL.some((re) => re.test(message));
}

const CONNECTION_LEVEL: readonly RegExp[] = [
   /Access denied for user '[^']*'@/i,
   /password authentication failed/i,
   /Login failed for user/i,
   /role "[^"]*" does not exist/i,
   /Incorrect username or password/i,
   /database "[^"]*" does not exist/i,
   /permission denied for database\b/i,
   /specified in the connect string does not exist or not authorized/i,
   /The requested (database|warehouse) does not exist or not authorized/i,
   /PERMISSION_DENIED\b[\s\S]*\bCAN_USE\b[\s\S]*\bwarehouse\b/i,
];

/**
 * Whether a query failed because a table or column it read is not there,
 * strictly: each warehouse's own missing-relation and missing-column forms,
 * never a binder or catalog error of the query's own making (a function that
 * does not exist or does not take its arguments). What starts a query's
 * input re-check.
 */
export function isMissingRelation(err: unknown): boolean {
   const code = (err as { code?: unknown } | null)?.code;
   // Postgres undefined_table and undefined_column; MySQL's no such table
   // and bad field.
   if (
      code === "42P01" ||
      code === "42703" ||
      code === "ER_NO_SUCH_TABLE" ||
      code === "ER_BAD_FIELD_ERROR" ||
      code === 1146 ||
      code === 1054
   ) {
      return true;
   }
   const message = errMessage(err);
   // DuckDB 2.0 words a catalog that is not attached as a missing table.
   if (isDuckDBCatalogMissing(message)) return false;
   return MISSING_RELATION.some((re) => re.test(message));
}

/**
 * The table that a query failed for the lack of ({@link isMissingRelation}), in the
 * parts of its name that the engine gives. Undefined for a missing column, and where the
 * engine does not say which: never read from the SQL that some engines quote after it.
 */
export function missingTableName(err: unknown): string[] | undefined {
   const message = errMessage(err);
   for (const re of MISSING_TABLE) {
      const name = re.exec(message)?.[1];
      if (name) return name.replace(/["`[\]]/g, "").split(/[.:]/);
   }
   return undefined;
}

const MISSING_TABLE: readonly RegExp[] = [
   // DuckDB
   /Catalog Error: Table with name (.+?) does not exist/,
   // Postgres
   /\brelation "([^"]+)" does not exist/,
   // BigQuery
   /Not found: Table (\S+)/,
   // Snowflake
   /\bObject '([^']+)' does not exist/i,
   // MySQL, Trino
   /\bTable '([^']+)' (?:doesn't|does not) exist/i,
   // SQL Server
   /Invalid object name '([^']+)'/i,
   // Databricks
   /TABLE_OR_VIEW_NOT_FOUND\][^`]*((?:`[^`]+`\.?)+)/,
];

const MISSING_RELATION: readonly RegExp[] = [
   // DuckDB
   /Binder Error: (Referenced column|Table)/,
   /Catalog Error: Table with name .* does not exist/,
   // Postgres
   /\b(column|relation) "[^"]+" does not exist/,
   // BigQuery
   /Unrecognized name:|Not found: (Table|Dataset)/,
   // Snowflake
   /invalid identifier|does not exist or not authorized/i,
   // MySQL, SQLite
   /\bUnknown column\b|\bTable '[^']+' doesn't exist|\bno such (table|column)\b/i,
   // SQL Server
   /Invalid (object|column) name/i,
   // Databricks
   /TABLE_OR_VIEW_NOT_FOUND|UNRESOLVED_COLUMN/,
   // Trino
   /\bTable '[^']+' does not exist|\bColumn '[^']+' cannot be resolved/,
];

/**
 * Whether a query failed because a column it read no longer has the type the
 * model reads it as: each warehouse's own type-error forms (a function or
 * operator that does not take the column's type, a cast of its values that
 * fails). A query's own type mistake reads the same, so this is targeted
 * rather than strict: a query-started re-check that refuses nothing backs off
 * (docs/inputs.md, §4, "At query time").
 */
export function isTypeRejection(err: unknown): boolean {
   const e = err as { code?: unknown; sqlState?: unknown } | null;
   // Postgres undefined_function ("function sum(text) does not exist",
   // "operator does not exist: text > integer") and datatype_mismatch;
   // Snowflake's invalid_character_value_for_cast, read from its sqlState
   // (its `code` is its own error number).
   if (e?.code === "42883" || e?.code === "42804") return true;
   if (e?.sqlState === "22018") return true;
   return TYPE_REJECTION.some((re) => re.test(errMessage(err)));
}

const TYPE_REJECTION: readonly RegExp[] = [
   // DuckDB
   /Binder Error: No function matches the given name and argument types/,
   /Binder Error: Cannot compare values of type/,
   /Conversion Error:/,
   // Postgres, when the driver's code did not survive
   /\boperator does not exist: /,
   /\bfunction \w+\([^)]*\) does not exist/,
   // BigQuery
   /No matching signature for /,
   // Snowflake
   /Numeric value '[^']*' is not recognized/,
];

/**
 * Whether `message` is DuckDB's answer that a query's own SQL is wrong: it
 * does not parse, or, when it last ran on DuckDB 1.x (`ranDuckdb1`), it uses
 * a function, or types with one, that this DuckDB does not take. SQL that ran
 * on this DuckDB fails so only for its data (a CSV with no rows yet reads as
 * text), which can come back, as can a table, a column or a catalog.
 */
export function isDuckDBSqlRefused(
   message: string,
   ranDuckdb1: boolean,
): boolean {
   return (
      SQL_NOT_PARSED.test(message) ||
      (ranDuckdb1 && SQL_NOT_BOUND.some((re) => re.test(message)))
   );
}

const SQL_NOT_PARSED =
   /^(Parser Error: |Binder Error: Deprecated lambda arrow )/;
const SQL_NOT_BOUND: readonly RegExp[] = [
   /^Binder Error: No function matches the given name and argument types /,
   /^Binder Error: Cannot (compare|mix) values of type /,
   /^Catalog Error: (\w+ )*Function with name \S+ does not exist!/,
];

/**
 * Whether a query's failure starts its version's input re-check: a table or
 * column gone ({@link isMissingRelation}), or a column whose type changed
 * ({@link isTypeRejection}).
 */
export function startsInputRecheck(err: unknown): boolean {
   return isMissingRelation(err) || isTypeRejection(err);
}
