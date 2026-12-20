// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Loading a file into a DuckLake destination as a table
 * ({@link loadStorageTable}), and applying Parquet objects to a table
 * by key under a schema contract ({@link mergeStorageTable}), with the reader
 * SQL and the refusals around them. Read by catalog_admin.ts.
 *
 * Effects: one DuckLake transaction per table on a transient read-write
 * session. A load reads only under the destination's data path, and renders
 * a caller's reader options as typed literals, never spliced text.
 */

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import path from "path";
import { components } from "../../api";
import { duckDBByteSize } from "../../config";
import {
   BadRequestError,
   ConflictError,
   logInternalFailure,
} from "../../errors";
import { attachDuckLakeReadWrite } from "../connections/connection";
import {
   recordedCatalogSettings,
   stripTrailingSlashes,
} from "../connections/types/ducklake_catalog";
import { redactSecrets } from "../../redaction";
import {
   runInternalSQL,
   runInternalStatement,
} from "../duckdb/duckdb_lockdown";
import {
   escapeSQL,
   installAndLoadExtension,
} from "../duckdb/duckdb_session_setup";
import { commitMessageSql } from "../materialization/domain/duckdb_sql";
import {
   applyLoadSessionSettings,
   CommitOutcomeUnknownError,
   createLocalDataPaths,
   inTransaction,
   isCatalogDestination,
   type IsolatedSessionConnection,
   lockDownDestinationSession,
   pinSessionToUTC,
   withIsolatedSession,
} from "../materialization/run/materialization_build_session";
import { nullSafeKeyMatch } from "../materialization/run/incremental_apply";
import { quoteIdentifier } from "../core/quoting";
import { errMessage } from "../../utils";
import { STORAGE_DIALECT } from "../materialization/domain/dialect";
import { losslessWidening } from "../materialization/domain/lossless_widening";
import { runSQLBounded } from "../core/bounded_sql";

type ApiConnection = components["schemas"]["Connection"];

export type LoadFormat = "csv" | "parquet" | "xlsx" | "json";

/**
 * Reader options a caller may pass, each typed and rendered as a literal: an
 * allowlist, never a string spliced into SQL.
 */
export interface LoadOptions {
   header?: boolean;
   delimiter?: string;
   sheet?: string;
   skip?: number;
}

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*$/;
/** A `k=v` directory above an object would otherwise replace its column k with the path's text; read_xlsx has no such parameter. */
const NO_HIVE = "hive_partitioning = false";

/** The reader call for one object, with only allowlisted, typed options. */
export function readerSql(
   uri: string,
   format: LoadFormat,
   options: LoadOptions = {},
): string {
   const path = `'${escapeSQL(uri)}'`;
   const args: string[] = [];
   if (format === "csv") {
      if (options.header !== undefined) {
         args.push(`header = ${options.header ? "true" : "false"}`);
      }
      if (options.delimiter !== undefined) {
         if (
            typeof options.delimiter !== "string" ||
            options.delimiter.length !== 1
         ) {
            throw new BadRequestError(
               "'delimiter' must be a single character.",
            );
         }
         args.push(`delim = '${escapeSQL(options.delimiter)}'`);
      }
      if (options.skip !== undefined) {
         if (!Number.isInteger(options.skip) || options.skip < 0) {
            throw new BadRequestError("'skip' must be a non-negative integer.");
         }
         args.push(`skip = ${options.skip}`);
      }
      return `read_csv(${[path, ...args, NO_HIVE].join(", ")})`;
   }
   if (format === "xlsx") {
      if (options.header !== undefined) {
         args.push(`header = ${options.header ? "true" : "false"}`);
      }
      if (options.sheet !== undefined) {
         if (typeof options.sheet !== "string" || options.sheet.length === 0) {
            throw new BadRequestError("'sheet' must be a sheet name.");
         }
         args.push(`sheet = '${escapeSQL(options.sheet)}'`);
      }
      return `read_xlsx(${[path, ...args].join(", ")})`;
   }
   if (format === "json") {
      return `read_json_auto(${[path, NO_HIVE].join(", ")})`;
   }
   return `read_parquet(${[path, NO_HIVE].join(", ")})`;
}

/**
 * Refuses an object outside the catalog's data path: the session holds only
 * that location's credential, and a load may read nothing else. A sibling
 * prefix that merely shares the string (`…/ds_a` vs `…/ds_ab`) is outside.
 */
export function assertUnderDataPath(uri: string, dataPath: string): void {
   const root = stripTrailingSlashes(dataPath);
   const outside = () =>
      new BadRequestError(
         `The object must sit under the catalog's data path (${root}/).`,
      );
   if (!root || !uri.startsWith(`${root}/`)) throw outside();
   // A prefix match is only a containment check when nothing in the rest can
   // climb or fan out: DuckDB resolves `..` in a local path, and its readers
   // expand glob patterns, so either would read outside the prefix through a
   // string that starts inside it.
   const rest = uri.slice(root.length + 1);
   if (
      rest.length === 0 ||
      /[\\*?[\]{}]/.test(rest) ||
      rest
         .split("/")
         .some((part) => part === "" || part === "." || part === "..")
   ) {
      throw outside();
   }
   // A local path is also resolved, so no spelling of it lands elsewhere.
   if (!/^[a-z][a-z0-9+.-]*:\/\//i.test(uri)) {
      const resolved = path.resolve(uri);
      if (!resolved.startsWith(`${path.resolve(root)}${path.sep}`)) {
         throw outside();
      }
   }
}

/**
 * Loads one object into a table of a DuckLake destination, for an orchestrator
 * that stages a file in the destination's own bucket.
 *
 * - The object must sit under the destination's `bucketUrl`: the session holds
 *   only that bucket's credential, and a load may read nothing else.
 * - The bytes are rewritten as the catalog's own Parquet, never registered in
 *   place, so an encrypted catalog stays encrypted throughout.
 * - One DuckLake transaction: a reader sees the old table or the new one.
 *   `create` refuses a table that exists (409); `replace` swaps it.
 * - A transient session with the build session's teardown, so it strands no
 *   catalog backend.
 */
export async function loadStorageTable(params: {
   destinationName: string;
   destinationConnection: ApiConnection;
   schemaName: string;
   tableName: string;
   uri: string;
   format: LoadFormat;
   options?: LoadOptions;
   mode: "create" | "replace";
   record: CopyRecord;
   /** Throws when the caller's exclusion on the table is gone; called right before the commit. */
   assertLockHeld: () => Promise<void>;
}): Promise<{ rowCount: number; columns: { name: string; type: string }[] }> {
   const reader = readerSql(params.uri, params.format, params.options);
   return withLoadSession(
      {
         ...params,
         purpose: "load",
         uris: [params.uri],
         extensions: params.format === "xlsx" ? ["excel"] : [],
      },
      (session) =>
         writeTableAs(session, params, reader, (error) =>
            objectUnreadable(error, [params.uri], true),
         ),
   );
}

/**
 * The session an admin table write that reads objects runs on: an isolated
 * session with the load settings, the destination attached read-write, every
 * object checked against the destination's data path (configured, or recorded by
 * the attach), `extensions` loaded, and the session confined to that path
 * (duckdb_lockdown.ts) before `fn` runs. The reader takes caller options, so
 * nothing outside the data path may be read.
 */
async function withLoadSession<T>(
   params: {
      purpose: string;
      destinationName: string;
      destinationConnection: ApiConnection;
      schemaName: string;
      tableName: string;
      uris: readonly string[];
      extensions?: string[];
   },
   fn: (session: IsolatedSessionConnection) => Promise<T>,
): Promise<T> {
   const { destinationName, destinationConnection, schemaName, tableName } =
      params;
   if (
      !isCatalogDestination(destinationConnection) ||
      !destinationConnection.ducklakeConnection
   ) {
      throw new BadRequestError(
         `Storage destination '${destinationName}' is not DuckLake; only a DuckLake catalog takes a load.`,
      );
   }
   if (!IDENT.test(schemaName) || !IDENT.test(tableName)) {
      throw new BadRequestError(
         "Schema and table names must be plain identifiers.",
      );
   }
   // A configured data path is checked before anything attaches; with none,
   // the catalog's recorded path is checked once it is attached.
   const ducklake = destinationConnection.ducklakeConnection;
   const configuredPath = ducklake.storage?.bucketUrl;
   if (configuredPath) {
      for (const uri of params.uris) assertUnderDataPath(uri, configuredPath);
   }

   return withIsolatedSession(
      `${params.purpose}_${destinationName}`,
      async (session) => {
         await applyLoadSessionSettings(session);
         await attachDuckLakeReadWrite(session, destinationName, ducklake);
         if (!configuredPath) {
            const recorded = await recordedCatalogSettings(
               session,
               destinationName,
               ducklake.catalog?.metadataSchema,
            );
            for (const uri of params.uris) {
               assertUnderDataPath(uri, recorded.data_path ?? "");
            }
         }
         for (const extension of params.extensions ?? []) {
            await installAndLoadExtension(session, extension);
         }
         const allow = configuredPath ? [configuredPath] : [];
         // The load writes the destination's table files.
         createLocalDataPaths(session, allow);
         await lockDownDestinationSession(session, allow);
         return fn(session);
      },
   );
}

/**
 * read_xlsx reports a workbook it cannot use (a sheet that isn't there, no rows, not a zip) as Binder or IO errors.
 * A remote object cut short mid-download could also read as "Failed to open zip": that rare transient answers a terminal 422.
 */
const XLSX_CONTENT =
   /^Binder Error: (Sheet ".*" not found in xlsx file|Invalid range|No rows found in xlsx file|No sheets found|No \[Content_Types\]\.xml found)|^IO Error: Failed to open zip for reading/;

/**
 * What a reader's failure says of the objects it read: `missing` (nothing at
 * the URI) or `content` (not Parquet, or a value its column's type cannot hold),
 * neither of which a retry cures. Null for anything else -- a storage error, a
 * refused credential, a full spill disk -- which a retry may cure, so it stays a 500.
 * A missing local file counts only when the message names one of `uris`, since a
 * spill file can go missing too.
 */
function readerFault(
   error: Error,
   uris: readonly string[],
): "missing" | "content" | null {
   const message = error.message;
   if (
      /^(Invalid Input|Conversion) Error:|^Invalid Error: TProtocolException/.test(
         message,
      ) ||
      XLSX_CONTENT.test(message)
   ) {
      return "content";
   }
   if (!/^(IO|HTTP) Error:/.test(message)) return null;
   if (
      /No files found that match the pattern|\bHTTP 404\b|\b404 \(Not Found\)/.test(
         message,
      ) ||
      (/No such file or directory/.test(message) &&
         uris.some((uri) => message.includes(uri)))
   ) {
      return "missing";
   }
   return null;
}

/** Where DuckDB starts echoing the statement it failed, which names every object it read. */
const ECHOED_SQL = /\n\s*LINE \d+:/;

/**
 * DuckDB's words for a reader's failure, each URI replaced by its label and the
 * SQL it echoes after `LINE` dropped. A URI the reader respelled
 * (`https://storage.googleapis.com/…`, percent-encoded) matches no label, so
 * every storage URL left is redacted.
 */
function readerWords(
   error: Error,
   labels: readonly (readonly [uri: string, label: string])[],
): string {
   let words = error.message.split(ECHOED_SQL)[0];
   // Longest first, so a URI that prefixes another never splits it.
   for (const [uri, label] of [...labels].sort(
      ([a], [b]) => b.length - a.length,
   )) {
      words = words.split(uri).join(label);
   }
   return redactSecrets(words).trim();
}

/**
 * `CREATE [OR REPLACE] TABLE <destination>.<schema>.<table> AS SELECT * FROM
 * <from>` on a session that has the destination attached read-write, with
 * inlining off, and the table's row count and columns after.
 *
 * `refused` classifies a failure of that statement alone: the error it returns
 * is thrown in place of the original (the load passes {@link objectUnreadable}).
 * It never sees the flush, count or describe that follow, which fail against the
 * catalog after the table is committed, so a retry would meet the table.
 *
 * Exported as a test seam: its callers reach it only after a DuckLake attach,
 * which needs a Postgres catalog, so a spec drives it on a file catalog.
 */
export async function writeTableAs(
   session: IsolatedSessionConnection,
   params: {
      destinationName: string;
      schemaName: string;
      tableName: string;
      mode: "create" | "replace";
      /** Committed with the table, on its snapshot. */
      record: CopyRecord;
      /** Throws when the caller's exclusion on the table is gone; called right before the commit. */
      assertLockHeld: () => Promise<void>;
   },
   from: string,
   refused?: (error: unknown) => Error | null,
): Promise<{ rowCount: number; columns: { name: string; type: string }[] }> {
   const { destinationName, schemaName, tableName } = params;
   // Rows go to Parquet, never into the catalog database: inlining off for this
   // session, and the flush below for a catalog that records its own limit.
   await session.runSQL("SET ducklake_default_data_inlining_row_limit = 0");
   const target = [destinationName, schemaName, tableName]
      .map((part) => quoteIdentifier(part, STORAGE_DIALECT))
      .join(".");
   const create =
      params.mode === "replace" ? "CREATE OR REPLACE TABLE" : "CREATE TABLE";
   try {
      await inTransaction(
         session,
         target,
         async () => {
            try {
               await session.runSQL(
                  `${create} ${target} AS SELECT * FROM ${from}`,
               );
            } catch (error) {
               throw refused?.(error) ?? error;
            }
            await setCommitRecord(
               session,
               destinationName,
               `put ${schemaName}.${tableName}`,
               params.record,
            );
            const snapshot = await currentSnapshot(session, destinationName);
            await params.assertLockHeld();
            return snapshot;
         },
         "Failed to roll back a table write",
         (snapshot) => snapshot,
      );
   } catch (error) {
      // At the CREATE or, across sessions, at the COMMIT.
      if (params.mode === "create" && lostCreateRace(error)) {
         throw tableAlreadyExists(destinationName, schemaName, tableName);
      }
      throw error;
   }
   // The SET above is only DuckLake's default: a catalog that records its own
   // data_inlining_row_limit (dataInliningRowLimit on POST/PATCH) keeps it, so a
   // table under that limit would sit as rows in the catalog database,
   // unencrypted whatever the catalog's encryption. Flush them to its Parquet.
   // The table is committed: what fails from here is not a write that left nothing behind.
   try {
      await flushInlinedRows(session, destinationName, schemaName, tableName);
      const counted = rows(
         await runSQLBounded(session, `SELECT count(*) AS n FROM ${target}`),
      );
      return {
         rowCount: Number(counted[0]?.n ?? 0),
         columns: await describeColumns(session, target),
      };
   } catch (error) {
      return afterCommit(error);
   }
}

/**
 * A create another transaction won, in DuckDB's and DuckLake's own words: the bind-time
 * "Catalog Error: ... already exists" in one session, DuckLake's commit-time conflict across
 * sessions. Anchored on the wording, since a name or a cell a message quotes may hold "created"
 * or "already exists".
 */
export const lostCreateRace = (
   error: unknown,
   kind: "table" | "schema" = "table",
) => {
   const message = errMessage(error);
   return kind === "table"
      ? /^Catalog Error: Table with name .* already exists/.test(message) ||
           /Transaction conflict - attempting to create \w+ .* - but this \w+ has been created by another transaction already/.test(
              message,
           )
      : /^Catalog Error: Schema with name .* already exists/.test(message) ||
           /Transaction conflict - attempting to create schema with name .* - but another transaction has created a schema with this name already/.test(
              message,
           );
};

/** DuckLake's commit-time refusal of a write into a schema another transaction dropped after this one began. */
export const schemaDroppedMeanwhile = (error: unknown) =>
   /Transaction conflict - attempting to .* - but another transaction has dropped this schema/.test(
      errMessage(error),
   );

const tableAlreadyExists = (
   destination: string,
   schema: string,
   table: string,
) =>
   new ConflictError(
      `Table '${schema}.${table}' already exists in '${destination}'.`,
   );

/** Sets the author, message and, when given, the record of the snapshot the session's transaction commits. */
function setCommitRecord(
   session: DuckDBConnection,
   destinationName: string,
   message: string,
   record?: LoadRecord | TableRecord,
   author: string = LOAD_COMMIT_AUTHOR,
): Promise<void> {
   return runInternalStatement(
      session,
      commitMessageSql(
         destinationName,
         author,
         message,
         record === undefined ? undefined : JSON.stringify(record),
      ),
   );
}

/** Moves the rows a table holds inlined in the catalog database into Parquet; a table with none is untouched. */
async function flushInlinedRows(
   session: DuckDBConnection,
   destinationName: string,
   schemaName: string,
   tableName: string,
): Promise<void> {
   await session.runSQL(
      `CALL ducklake_flush_inlined_data('${escapeSQL(destinationName)}', schema_name => '${escapeSQL(schemaName)}', table_name => '${escapeSQL(tableName)}')`,
   );
}

/** The columns of a table, temporary table or `SELECT`, as DuckDB names and types them; `notNull` only when the column is NOT NULL. */
async function describeColumns(
   session: DuckDBConnection,
   relation: string,
): Promise<Column[]> {
   return rows(await runSQLBounded(session, `DESCRIBE ${relation}`)).map(
      (r) => ({
         name: String(r.column_name),
         type: String(r.column_type),
         ...(r.null === "NO" ? { notNull: true } : {}),
      }),
   );
}

function rows(result: unknown): Record<string, unknown>[] {
   const r = result as
      | { rows?: Record<string, unknown>[] }
      | Record<string, unknown>[];
   return Array.isArray(r) ? r : (r?.rows ?? []);
}

/** What a keyed load answers: counts of rows, with the cursor column's greatest value. */
export interface LoadResult {
   rowsInserted: number;
   rowsReplaced: number;
   rowsUnchanged: number;
   rowsDeleted: number;
   /** Rows dropped because the table's stored row of their key has a greater cursor. */
   rowsStale: number;
   rowCount: number;
   cursorMax: string | null;
   cursorType?: string;
   /** Present on a load that wrote: the names of the columns it added (every written column when it created the table) and widened. */
   columnsAdded?: string[];
   columnsWidened?: string[];
}

/** The author a table write's snapshot carries. */
export const LOAD_COMMIT_AUTHOR = "publisher-admin";

/** What a record starts with, which a reader matches as text: a record of one kind is never read as the other's, whatever an older replica checks. */
export const LOAD_RECORD_PREFIX = '{"publisherLoad":1,';
export const TABLE_RECORD_PREFIX = '{"publisherTable":1,';
/** The start of a `define` record: what marks a table a define made. */
export const DEFINE_RECORD_PREFIX = `${TABLE_RECORD_PREFIX}"kind":"define"`;

/** The start of a `copy` record: what a keyed copy's replay reads. */
export const COPY_RECORD_PREFIX = `${TABLE_RECORD_PREFIX}"kind":"copy"`;

/** The record of a `{source}` copy, on the snapshot that writes the table. */
export interface CopyRecord {
   publisherTable: 1;
   kind: "copy";
   /** The SHA-256 of the `Idempotency-Key`, which is all the record keeps of it. */
   keyDigest?: string;
   requestDigest: string;
   /** Whether the table was new, not replaced. */
   created: boolean;
}

/** The record of a table write that is not a load, on the snapshot that creates the table. */
export type TableRecord = { publisherTable: 1; kind: "define" } | CopyRecord;

/**
 * A load's record: the `extra_info` of the snapshot it commits, so it is
 * atomic with the data, readable by every replica and expires with the
 * snapshot. `table` is the folded `<schema>.<table>`; digests are SHA-256 hex.
 */
export interface LoadRecord {
   publisherLoad: 1;
   id: string;
   table: string;
   keyDigest?: string;
   requestDigest: string;
   mode: "merge" | "replace";
   result: LoadResult;
}

/** What a load reports: its counts, and whether it committed a snapshot. */
export interface LoadOutcome {
   result: LoadResult;
   /** Present when the load committed: the snapshot its transaction read, a floor below its own snapshot for finding its record. */
   committedAfter?: number;
   /** Present when the load committed nothing: the snapshot its transaction read, the floor of any file its flush writes. */
   readAt?: number;
}

type LoadRefusalReason =
   | "LOAD_COLUMN_MISMATCH"
   | "LOAD_DELETE_LIMIT_EXCEEDED"
   | "LOAD_REPLACE_LIMIT_EXCEEDED"
   | "OBJECT_UNREADABLE";

/** A load or table PUT the request's objects or the table's contract refuse: 422 with `reason`, and `detail` for the caller to act on. */
export class LoadRefusalError extends Error {
   constructor(
      readonly reason: LoadRefusalReason,
      message: string,
      readonly detail?: Record<string, unknown>,
   ) {
      super(message);
   }
}

interface Column {
   name: string;
   type: string;
   notNull?: boolean;
}

/** A column of the table a load writes, as the load's statements read it. */
interface LoadColumn {
   /** The table's spelling when it has the column, else the objects'. */
   name: string;
   /** The table's type when it has the column, else the objects'. */
   type: string;
   inStage: boolean;
   inTable: boolean;
}

/** The columns a load settles on once the objects are checked against the table. */
interface LoadLayout {
   keys: string[];
   /** The type of each of `keys`, in order. */
   keyTypes: string[];
   /** Every non-key column of the table after the load. */
   columns: LoadColumn[];
   /** Columns of the objects the table lacks, added before the rows are written. */
   added: Column[];
   /** Columns of the table the objects type wider without loss, each with the objects' type, set before the rows are written. */
   retyped: Column[];
   /** The non-key columns the objects and the table both have that the table holds NOT NULL, whose staged values are checked. */
   notNull: LoadColumn[];
   /** `type` is absent for a cursor the objects type NULL on a first load. `comparable`: the objects and the table both have the column, so a staged row can be older than a stored one. */
   cursor?: {
      name: string;
      type?: string;
      maxSql: string;
      comparable: boolean;
   };
   /** The replace's scope: the column as the table spells it, and the type its values are cast to. */
   scope?: { name: string; type: string; values: string[] };
}

const STAGE = quoteIdentifier("__publisher_stage", STORAGE_DIALECT);
const CHANGES = quoteIdentifier("__publisher_changes", STORAGE_DIALECT);
/** The keys of the staged rows dropped as stale, which a replace must not delete. */
const STALE = quoteIdentifier("__publisher_stale", STORAGE_DIALECT);
/** Reserved for the load's own columns; a column of the objects may not start with it. */
const HELPER_PREFIX = "__publisher_";

const q = (name: string) => quoteIdentifier(name, STORAGE_DIALECT);
export const quotedList = (values: readonly string[]) =>
   values.map((v) => `'${escapeSQL(v)}'`).join(", ");
/** DuckDB matches names by ASCII case, so a collision is judged the same way. */
const fold = (name: string) => name.replace(/[A-Z]/g, (c) => c.toLowerCase());
const readObjects = (uris: readonly string[], options: string[] = []) =>
   `read_parquet(${[`[${quotedList(uris)}]`, NO_HIVE, ...options].join(", ")})`;
/** The objects read as one table: a column an object lacks is NULL, and one they type differently takes the type that holds both. */
const readObjectsByName = (uris: readonly string[], options: string[] = []) =>
   readObjects(uris, ["union_by_name = true", ...options]);

const SIGNED_INTEGERS = ["TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT"];
const UNSIGNED_INTEGERS = [
   "UTINYINT",
   "USMALLINT",
   "UINTEGER",
   "UBIGINT",
   "UHUGEINT",
];

type CursorKind =
   | "integer"
   | "date"
   | "timestamp"
   | "timestamp_ns"
   | "timestamptz";

function cursorKind(type: string): CursorKind | undefined {
   const t = type.toUpperCase();
   if (SIGNED_INTEGERS.includes(t) || UNSIGNED_INTEGERS.includes(t)) {
      return "integer";
   }
   if (t === "DATE") return "date";
   if (["TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS"].includes(t)) {
      return "timestamp";
   }
   if (t === "TIMESTAMP_NS") return "timestamp_ns";
   if (t === "TIMESTAMP WITH TIME ZONE") return "timestamptz";
   return undefined;
}

/** The cursor's greatest value as text: an integer exactly, a date or time as ISO 8601 (UTC for a zoned one). */
function cursorMaxSql(name: string, kind: CursorKind): string {
   const max = `max(${q(name)})`;
   switch (kind) {
      case "integer":
         return `${max}::VARCHAR`;
      case "date":
         return `strftime(${max}, '%Y-%m-%d')`;
      case "timestamp":
         return `strftime(${max}, '%Y-%m-%dT%H:%M:%S.%f')`;
      case "timestamp_ns":
         return `strftime(${max}, '%Y-%m-%dT%H:%M:%S.%n')`;
      case "timestamptz":
         return `strftime(${max} AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%S.%fZ')`;
   }
}

function contractRefusal(
   violation: string,
   column: string,
   message: string,
   types: { tableType?: string; loadType?: string } = {},
): LoadRefusalError {
   return new LoadRefusalError("LOAD_COLUMN_MISMATCH", message, {
      column,
      tableType: types.tableType ?? null,
      loadType: types.loadType ?? null,
      violation,
   });
}

/**
 * Settles a load's columns against the table's, or refuses it: a column the
 * table lacks is added; one it has keeps its type when the objects' type widens
 * into it without loss ({@link losslessWidening}), takes the objects' type when
 * that widens the table's, and is refused otherwise, because a narrowing insert
 * casts without error. Every key must be a column of both, and the cursor a
 * column of the objects the cursor kinds cover. A table column named like the
 * load's own helper columns is refused, since it would shadow them in the
 * plan, and so is a NOT NULL column of the table the objects lack. `table` is
 * null for a table that does not exist yet. `nullTyped` names the columns
 * every object types NULL ({@link sourceColumns}), which are not in `stage`: a
 * key among them is a NULL key, and a cursor among them has no value. Under
 * `missingColumns: "refuse"` a table column that any object lacks (`partial`,
 * from {@link sourceColumns}) is refused; one they type NULL they do have. A `scope` column is a string, integer or DATE
 * column of both sides, like a key.
 */
export function loadLayout(
   params: {
      key: readonly string[];
      cursor?: string;
      missingColumns?: "write_null" | "refuse";
      scope?: { column: string; values: readonly string[] };
   },
   stage: readonly Column[],
   table: readonly Column[] | null,
   nullTyped: readonly string[] = [],
   partial: readonly string[] = [],
): LoadLayout {
   const shadowing = table?.find((c) => fold(c.name).startsWith(HELPER_PREFIX));
   if (shadowing) {
      throw contractRefusal(
         "reserved_name",
         shadowing.name,
         "A column of the table is reserved by the load.",
      );
   }
   const stageByName = new Map(stage.map((c) => [fold(c.name), c]));
   const tableByName = new Map((table ?? []).map((c) => [fold(c.name), c]));
   const columns: LoadColumn[] = [];
   const added: Column[] = [];
   const retyped = new Map<string, Column>();
   for (const s of stage) {
      const t = tableByName.get(fold(s.name));
      if (t && !losslessWidening(s.type, t.type)) {
         if (!losslessWidening(t.type, s.type)) {
            throw contractRefusal(
               "type_change",
               t.name,
               `Column '${t.name}' is ${t.type} in the table and ${s.type} in the objects.`,
               { tableType: t.type, loadType: s.type },
            );
         }
         retyped.set(fold(s.name), { name: t.name, type: s.type });
      }
      if (!t && table) added.push(s);
      columns.push({
         name: t?.name ?? s.name,
         type: retyped.get(fold(s.name))?.type ?? t?.type ?? s.type,
         inStage: true,
         inTable: !!t,
      });
   }
   for (const t of table ?? []) {
      if (!stageByName.has(fold(t.name))) {
         columns.push({
            name: t.name,
            type: t.type,
            inStage: false,
            inTable: true,
         });
      }
   }
   const keyColumns = params.key.map((key) => {
      const s = stageByName.get(fold(key));
      const t = tableByName.get(fold(key));
      if (!s && nullTyped.some((n) => fold(n) === fold(key))) {
         throw contractRefusal(
            "null_key",
            key,
            "The objects hold a row with a NULL key.",
         );
      }
      if (!s || (table && !t)) {
         throw contractRefusal(
            "missing_key",
            key,
            `Key column '${key}' is not a column of ${s ? "the table" : "the objects"}.`,
            { tableType: t?.type, loadType: s?.type },
         );
      }
      return {
         name: t?.name ?? s.name,
         type: retyped.get(fold(key))?.type ?? t?.type ?? s.type,
      };
   });
   const keys = keyColumns.map((k) => k.name);
   const keyNames = new Set(keys.map(fold));
   const loaded = columns.filter((c) => !keyNames.has(fold(c.name)));
   const named = (names: readonly string[], c: LoadColumn) =>
      names.some((n) => fold(n) === fold(c.name));
   const absent =
      params.missingColumns === "refuse"
         ? loaded.find(
              (c) =>
                 c.inTable &&
                 (named(partial, c) || (!c.inStage && !named(nullTyped, c))),
           )
         : undefined;
   if (absent) {
      throw contractRefusal(
         "missing_column",
         absent.name,
         `Column '${absent.name}' is in the table and not in the objects.`,
         { tableType: absent.type },
      );
   }
   const lacking = loaded.find(
      (c) => !c.inStage && tableByName.get(fold(c.name))?.notNull,
   );
   if (lacking) {
      throw contractRefusal(
         "not_null",
         lacking.name,
         `Column '${lacking.name}' is NOT NULL in the table and the objects have no value for it.`,
         { tableType: lacking.type },
      );
   }
   return {
      keys,
      keyTypes: keyColumns.map((k) => k.type),
      columns: loaded,
      added,
      retyped: [...retyped.values()],
      notNull: loaded.filter(
         (c) => c.inStage && tableByName.get(fold(c.name))?.notNull,
      ),
      cursor: cursorLayout(params.cursor, stageByName, tableByName, nullTyped),
      scope: scopeLayout(
         params.scope,
         stageByName,
         tableByName,
         table !== null,
         retyped,
      ),
   };
}

/** A scope column is a string, an integer or a DATE: the types a value written as text casts to and back from without loss. */
const scopeable = (type: string) =>
   type.toUpperCase() === "VARCHAR" ||
   type.toUpperCase() === "DATE" ||
   cursorKind(type) === "integer";

function scopeLayout(
   scope: { column: string; values: readonly string[] } | undefined,
   stageByName: Map<string, Column>,
   tableByName: Map<string, Column>,
   tableExists: boolean,
   retyped: Map<string, Column>,
): LoadLayout["scope"] {
   if (!scope) return undefined;
   const s = stageByName.get(fold(scope.column));
   const t = tableByName.get(fold(scope.column));
   if (!s || (tableExists && !t)) {
      throw contractRefusal(
         "scope_column",
         scope.column,
         `Scope column '${scope.column}' is not a column of ${s ? "the table" : "the objects"}.`,
         { tableType: t?.type, loadType: s?.type },
      );
   }
   const type = retyped.get(fold(scope.column))?.type ?? t?.type ?? s.type;
   if (!scopeable(type)) {
      throw contractRefusal(
         "scope_column",
         scope.column,
         `Scope column '${scope.column}' must be a string, integer or DATE column.`,
         { tableType: t?.type, loadType: s.type },
      );
   }
   return { name: t?.name ?? s.name, type, values: [...scope.values] };
}

function cursorLayout(
   cursor: string | undefined,
   stageByName: Map<string, Column>,
   tableByName: Map<string, Column>,
   nullTyped: readonly string[],
): LoadLayout["cursor"] {
   if (cursor === undefined) return undefined;
   const s = stageByName.get(fold(cursor));
   const t = tableByName.get(fold(cursor));
   if (!s) {
      const dropped = nullTyped.find((n) => fold(n) === fold(cursor));
      if (dropped === undefined) {
         throw contractRefusal(
            "missing_cursor",
            cursor,
            `Cursor column '${cursor}' is not a column of the objects.`,
         );
      }
      if (t && !cursorKind(t.type)) {
         throw contractRefusal(
            "cursor_type",
            cursor,
            `Cursor column '${cursor}' must be an integer, DATE or TIMESTAMP column.`,
            { tableType: t.type },
         );
      }
      return {
         name: t?.name ?? dropped,
         type: t?.type,
         maxSql: "NULL",
         comparable: false,
      };
   }
   const kind = cursorKind(s.type);
   if (!kind || (t && !cursorKind(t.type))) {
      throw contractRefusal(
         "cursor_type",
         cursor,
         `Cursor column '${cursor}' must be an integer, DATE or TIMESTAMP column.`,
         { tableType: t?.type, loadType: s.type },
      );
   }
   return {
      name: s.name,
      type: s.type,
      maxSql: cursorMaxSql(s.name, kind),
      comparable: !!t,
   };
}

/** One Parquet schema as `parquet_schema` lists it: flattened pre-order, the root first, each element with its child count, logical type and physical type. */
interface SchemaShape {
   names: readonly string[];
   kids: readonly number[];
   kinds: readonly (string | null)[];
   /** Each element's physical type, converted type, scale, precision and length, as one text. */
   types: readonly string[];
   /** One object that has this schema. */
   uri: string;
}

/** The names a load's own statements use for the stage's rows, besides `__publisher_…`. */
const RESERVED_NAMES = ["file_row_number", "rowid"];

/** What `parquet_schema` calls a column of no type: DuckDB's own spelling, and the one pyarrow's `null()` is written as. */
const NULL_TYPES = ["UNKNOWN", "NullType()"];
const isNullTyped = (kind: string | null | undefined) =>
   NULL_TYPES.includes(kind ?? "");

/** The columns at the top of a schema, each with the elements it spans: a nested column spans its children. */
function topLevelColumns(
   shape: SchemaShape,
): { name: string; from: number; to: number }[] {
   const { names, kids } = shape;
   const end = (i: number): number => {
      let next = i + 1;
      for (let child = 0; child < (kids[i] ?? 0); child++) next = end(next);
      return next;
   };
   const columns: { name: string; from: number; to: number }[] = [];
   let from = 1;
   for (let n = 0; n < (kids[0] ?? 0) && from < names.length; n++) {
      const to = end(from);
      columns.push({ name: names[from], from, to });
      from = to;
   }
   return columns;
}

/**
 * The columns the objects hold, from their schemas alone (see
 * {@link SchemaShape}; one per distinct schema, not one per object): the
 * columns at the top of each, shape by shape. A column typed NULL in every
 * object is not one of `columns` but is named in `nullTyped`, and objects that
 * leave no column are refused. A name the load reserves, one DuckDB cannot tell
 * from another by case (it renames the second `A_1`, a NULL-typed one
 * included), or one holding a NUL is refused.
 */
export function sourceColumns(shapes: readonly SchemaShape[]): {
   columns: string[];
   nullTyped: string[];
   /** The columns some schema lacks, whatever their type in the others. */
   partial: string[];
} {
   const nullTyped = new Map<string, boolean>();
   const held = new Map<string, number>();
   for (const shape of shapes) {
      const seen = new Set<string>();
      for (const { name, from } of topLevelColumns(shape)) {
         if (seen.has(name)) {
            throw contractRefusal(
               "case_collision",
               fold(name),
               `Column '${name}' appears twice in an object.`,
            );
         }
         seen.add(name);
         held.set(name, (held.get(name) ?? 0) + 1);
         nullTyped.set(
            name,
            (nullTyped.get(name) ?? true) && isNullTyped(shape.kinds[from]),
         );
      }
   }
   const present = [...nullTyped].filter(([, absent]) => !absent);
   if (present.length === 0) {
      throw contractRefusal(
         "no_columns",
         "",
         "The objects have no column to load.",
      );
   }
   // Over every physical name: DuckDB renames the second spelling whether or not the first is typed NULL.
   const byFold = new Map<string, string[]>();
   for (const name of nullTyped.keys()) {
      byFold.set(fold(name), [...(byFold.get(fold(name)) ?? []), name]);
   }
   for (const [name] of present) {
      if (
         name.includes("\0") ||
         fold(name).startsWith(HELPER_PREFIX) ||
         RESERVED_NAMES.includes(fold(name))
      ) {
         throw contractRefusal(
            "reserved_name",
            name,
            "A column name of the objects is reserved by the load or cannot be written.",
         );
      }
   }
   for (const [folded, spellings] of byFold) {
      if (spellings.length > 1) {
         throw contractRefusal(
            "case_collision",
            folded,
            `Columns ${spellings.map((s) => `'${s}'`).join(" and ")} differ only by case.`,
         );
      }
   }
   return {
      columns: present.map(([name]) => name),
      nullTyped: [...nullTyped].filter(([, absent]) => absent).map(([n]) => n),
      partial: [...held].filter(([, n]) => n < shapes.length).map(([n]) => n),
   };
}

/**
 * The columns the objects type in more than one way, each with one object of
 * every distinct type, from their schemas alone (a column typed NULL has no
 * type). `union_by_name` reads such a column as the one type that holds every
 * object's, and says nothing of the cast.
 */
export function typeVariants(
   shapes: readonly SchemaShape[],
): Map<string, string[]> {
   const byColumn = new Map<string, Map<string, string>>();
   for (const shape of shapes) {
      for (const { name, from, to } of topLevelColumns(shape)) {
         if (isNullTyped(shape.kinds[from])) continue;
         const type = JSON.stringify(
            [shape.names, shape.kids, shape.kinds, shape.types].map((list) =>
               list.slice(from, to),
            ),
         );
         const variants = byColumn.get(name) ?? new Map<string, string>();
         if (!variants.has(type)) variants.set(type, shape.uri);
         byColumn.set(name, variants);
      }
   }
   return new Map(
      [...byColumn]
         .filter(([, variants]) => variants.size > 1)
         .map(([name, variants]): [string, string[]] => [
            name,
            [...variants.values()],
         ]),
   );
}

/** The schemas of the objects, one row per distinct schema rather than one per object, in a fixed order. */
async function readSchemaShapes(
   session: DuckDBConnection,
   uris: readonly string[],
): Promise<SchemaShape[]> {
   const shapes = rows(
      await runSQLBounded(
         session,
         "SELECT names, kids, kinds, types, min(file_name) AS uri FROM (SELECT file_name, list(name) AS names, " +
            "list(coalesce(num_children, 0)) AS kids, list(logical_type) AS kinds, " +
            "list(concat_ws('|', type, converted_type, scale, precision, type_length)) AS types " +
            `FROM parquet_schema([${quotedList(uris)}]) GROUP BY file_name) ` +
            "GROUP BY names, kids, kinds, types ORDER BY names, kids, kinds, types",
      ),
   );
   return shapes.map((shape) => ({
      names: shape.names as string[],
      kids: (shape.kids as unknown[]).map(Number),
      kinds: shape.kinds as (string | null)[],
      types: shape.types as string[],
      uri: String(shape.uri),
   }));
}

/**
 * Refuses a column some object types in a way that does not convert without
 * loss ({@link losslessWidening}) to the type the objects are read together
 * as. Only the objects behind a differing type are described, in one
 * statement with the combined read.
 */
async function assertObjectTypesConvert(
   session: DuckDBConnection,
   uris: readonly string[],
   variants: ReadonlyMap<string, readonly string[]>,
): Promise<void> {
   if (variants.size === 0) return;
   const describe = (uri: string, reader: string) =>
      `SELECT '${escapeSQL(uri)}' AS uri, column_name, column_type FROM (DESCRIBE SELECT * FROM ${reader})`;
   const objects = [...new Set([...variants.values()].flat())];
   const described = rows(
      await runSQLBounded(
         session,
         [
            describe("", readObjectsByName(uris)),
            ...objects.map((uri) => describe(uri, readObjects([uri]))),
         ].join(" UNION ALL "),
      ),
   );
   const typeOf = new Map(
      described.map((r) => [
         `${r.uri}\0${r.column_name}`,
         String(r.column_type),
      ]),
   );
   for (const [column, objects] of variants) {
      const together = typeOf.get(`\0${column}`);
      for (const uri of objects) {
         const own = typeOf.get(`${uri}\0${column}`);
         if (own && together && !losslessWidening(own, together)) {
            throw contractRefusal(
               "type_change",
               column,
               `Column '${column}' is ${own} in an object and ${together} once the objects are read together.`,
               { loadType: own },
            );
         }
      }
   }
}

/**
 * The objects a load's reader refused ({@link readerFault}), as a 422 in DuckDB's
 * words, with each URI named by its place in `objects` and the SQL it echoes dropped.
 * A table PUT's one object has no place in a list, so `byName` names it by its file
 * name and gives no `detail`. Null for anything else (a storage or catalog failure),
 * which stays a 500. The original, which holds the staging path and the SQL, is
 * logged at warn. Exported for tests.
 */
export function objectUnreadable(
   error: unknown,
   uris: readonly string[],
   byName = false,
): LoadRefusalError | null {
   if (!(error instanceof Error) || !readerFault(error, uris)) return null;
   logInternalFailure("Load could not read an object", error, "warn");
   const said = error.message.split(ECHOED_SQL)[0];
   const object = uris.findIndex((uri) => said.includes(uri));
   const words = readerWords(
      error,
      uris.map(
         (uri, i) =>
            [uri, byName ? path.posix.basename(uri) : `objects[${i}]`] as const,
      ),
   );
   if (byName) return new LoadRefusalError("OBJECT_UNREADABLE", words);
   return new LoadRefusalError(
      "OBJECT_UNREADABLE",
      object < 0
         ? `An object of the load could not be read: ${words}`
         : `objects[${object}] could not be read: ${words}`,
      object < 0 ? undefined : { object },
   );
}

/**
 * The columns the objects hold, from their footers alone (no row is read) and
 * checked as a load checks them: {@link sourceColumns}, then each type they
 * differ in ({@link assertObjectTypesConvert}). The stage and a define both
 * start here.
 */
async function readObjectColumns(
   session: DuckDBConnection,
   uris: readonly string[],
): Promise<ReturnType<typeof sourceColumns>> {
   const shapes = await readSchemaShapes(session, uris);
   const source = sourceColumns(shapes);
   await assertObjectTypesConvert(session, uris, typeVariants(shapes));
   return source;
}

/**
 * Reads the objects into a temporary stage keyed by their position in the
 * request, which decides which of two rows of one key is later, and returns
 * its columns. Each row also carries its place in its own object. The join to
 * the positions is one hash join, where a per-row search of the list costs
 * seconds per million rows.
 */
async function createStage(
   session: DuckDBConnection,
   uris: readonly string[],
): Promise<{ columns: Column[]; nullTyped: string[]; partial: string[] }> {
   let nullTyped: string[];
   let partial: string[];
   try {
      const source = await readObjectColumns(session, uris);
      const columns = source.columns;
      nullTyped = source.nullTyped;
      partial = source.partial;
      const positions = uris
         .map((uri, i) => `('${escapeSQL(uri)}', ${i})`)
         .join(", ");
      const threads = Number(
         rows(
            await runSQLBounded(
               session,
               "SELECT current_setting('threads') AS n",
            ),
         )[0].n,
      );
      // Remote objects wait on storage, not the CPU: more threads for the read alone.
      await session.runSQL("SET threads = 4");
      try {
         await session.runSQL(
            `CREATE TEMP TABLE ${STAGE} AS SELECT ${columns.map((c) => `__r.${q(c)}`).join(", ")}, ` +
               "__u.pos AS __publisher_pos, __r.file_row_number AS __publisher_row " +
               `FROM ${readObjectsByName(uris, ["filename = '__publisher_file'", "file_row_number = true"])} AS __r ` +
               `LEFT JOIN (VALUES ${positions}) AS __u(uri, pos) ON __r.__publisher_file = __u.uri`,
         );
      } finally {
         try {
            await session.runSQL(`SET threads = ${threads}`);
         } catch {
            // The session is this load's own and is disposed with it.
         }
      }
   } catch (error) {
      throw objectUnreadable(error, uris) ?? error;
   }
   return {
      columns: (await describeColumns(session, STAGE)).filter(
         (c) => !c.name.startsWith(HELPER_PREFIX),
      ),
      nullTyped,
      partial,
   };
}

/** `column IN (…)` over a scope's values, each cast to the scope's type; not true for a NULL column. */
const inScope = (
   scope: NonNullable<LoadLayout["scope"]>,
   column: string,
): string =>
   `${column} IN (${scope.values
      .map((v) => `CAST('${escapeSQL(v)}' AS ${scope.type})`)
      .join(", ")})`;

/** The join condition of the stage (`__s`) to the table (`__t`) on plain `=` of the keys. */
const keyJoin = (keys: readonly string[]) =>
   keys.map((k) => `__s.${q(k)} = __t.${q(k)}`).join(" AND ");

/** Refuses a scope value that does not cast to the scope's type and back to the same text (a fraction into an integer, a month 13 into a DATE). */
async function assertScopeValues(
   session: DuckDBConnection,
   scope: NonNullable<LoadLayout["scope"]>,
): Promise<void> {
   const [bad] = rows(
      await runSQLBounded(
         session,
         `SELECT v FROM (VALUES ${scope.values.map((v) => `('${escapeSQL(v)}')`).join(", ")}) AS t(v) ` +
            `WHERE TRY_CAST(TRY_CAST(v AS ${scope.type}) AS VARCHAR) IS DISTINCT FROM v LIMIT 1`,
      ),
   );
   if (bad) {
      throw contractRefusal(
         "scope_value",
         scope.name,
         `Scope value '${String(bad.v)}' is not a ${scope.type} value as ${scope.type} writes it.`,
         { tableType: scope.type },
      );
   }
}

/**
 * The stage's row count and, when it can hold two rows of one key, the later
 * row of each (by object position, then place in the object). Refuses an
 * object whose name is not the URI it was given, a NULL key, a staged row
 * outside the scope (or, among the rows left, a staged key already stored
 * outside it, in `stored`, the table a keyed load plans against, null when
 * there is none), and a NULL in a column the table holds NOT NULL (among the
 * rows left). A staged row whose key is stored with a greater cursor is
 * dropped first, and its key is kept in {@link STALE}. Returns the rows left,
 * the cursor's greatest value over them, and the rows dropped as stale.
 */
async function settleStage(
   session: DuckDBConnection,
   layout: LoadLayout,
   stored: string | null,
): Promise<{ rows: number; cursorMax: string | null; stale: number }> {
   const keys = layout.keys.map(q);
   const required = layout.notNull.map((c) => q(c.name));
   const { scope, cursor } = layout;
   if (scope) await assertScopeValues(session, scope);
   const measure = async () => {
      const [r] = rows(
         await runSQLBounded(
            session,
            "SELECT count(*) AS n, count(*) FILTER (WHERE __publisher_pos IS NULL) AS strays, " +
               (scope
                  ? `count(*) FILTER (WHERE NOT coalesce(${inScope(scope, q(scope.name))}, FALSE)) AS out_of_scope, `
                  : "0 AS out_of_scope, ") +
               (keys.length > 0
                  ? `count(*) FILTER (WHERE ${keys.map((k) => `${k} IS NULL`).join(" OR ")}) AS null_keys, ` +
                    `count(DISTINCT ${keys.length === 1 ? keys[0] : `(${keys.join(", ")})`}) AS distinct_keys, `
                  : "0 AS null_keys, 0 AS distinct_keys, ") +
               required
                  .map(
                     (c, i) =>
                        `count(*) FILTER (WHERE ${c} IS NULL) AS nn${i}, `,
                  )
                  .join("") +
               `${cursor?.maxSql ?? "NULL"} AS cursor_max FROM ${STAGE}`,
         ),
      );
      return {
         rows: Number(r.n),
         strays: Number(r.strays),
         outOfScope: Number(r.out_of_scope),
         nullKeys: Number(r.null_keys),
         distinctKeys: Number(r.distinct_keys),
         nullRequired: required.map((_, i) => Number(r[`nn${i}`])),
         cursorMax: r.cursor_max == null ? null : String(r.cursor_max),
      };
   };
   let stats = await measure();
   if (stats.strays > 0) {
      throw new BadRequestError(
         "An object's name is not the URI it was given in 'objects'.",
      );
   }
   if (stats.nullKeys > 0) {
      throw contractRefusal(
         "null_key",
         layout.keys.join(", "),
         "The objects hold a row with a NULL key.",
      );
   }
   const outside = (
      what: string,
      { name, type }: NonNullable<LoadLayout["scope"]>,
   ) =>
      contractRefusal(
         "out_of_scope",
         name,
         `${what} outside the scope's values for '${name}'.`,
         { tableType: type },
      );
   if (scope && stats.outOfScope > 0) {
      throw outside("The objects hold a row with a NULL or a value", scope);
   }
   let stale = 0;
   if (stored !== null && cursor?.comparable && keys.length > 0) {
      await session.runSQL(
         `CREATE TEMP TABLE ${STALE} AS SELECT __s.rowid AS __publisher_rowid, ${keys.map((k) => `__s.${k}`).join(", ")} ` +
            `FROM ${STAGE} AS __s SEMI JOIN ${stored} AS __t ON ${keyJoin(layout.keys)} AND __t.${q(cursor.name)} > __s.${q(cursor.name)}`,
      );
      stale = Number(
         rows(
            await runSQLBounded(session, `SELECT count(*) AS n FROM ${STALE}`),
         )[0].n,
      );
      if (stale > 0) {
         await session.runSQL(
            `DELETE FROM ${STAGE} WHERE rowid IN (SELECT __publisher_rowid FROM ${STALE})`,
         );
         stats = await measure();
      }
   }
   // After the stale drop, which leaves rows this load never writes; matched against the whole table, since a key stored outside the scope must not be written a second time.
   if (
      scope &&
      stored !== null &&
      rows(
         await runSQLBounded(
            session,
            `SELECT 1 FROM ${STAGE} AS __s JOIN ${stored} AS __t ON ${keyJoin(layout.keys)} ` +
               `WHERE NOT coalesce(${inScope(scope, `__t.${q(scope.name)}`)}, FALSE) LIMIT 1`,
         ),
      ).length > 0
   ) {
      throw outside("A key of the objects is stored with a value", scope);
   }
   if (keys.length > 0 && stats.rows !== stats.distinctKeys) {
      await session.runSQL(
         `DELETE FROM ${STAGE} WHERE rowid IN (SELECT rowid FROM (SELECT rowid, row_number() OVER ` +
            `(PARTITION BY ${keys.join(", ")} ORDER BY __publisher_pos DESC, __publisher_row DESC) AS n ` +
            `FROM ${STAGE}) WHERE n > 1)`,
      );
      stats = await measure();
   }
   const nullIn = layout.notNull.find((_, i) => stats.nullRequired[i] > 0);
   if (nullIn) {
      throw contractRefusal(
         "not_null",
         nullIn.name,
         `Column '${nullIn.name}' is NOT NULL in the table and the objects hold a row with a NULL in it.`,
         { tableType: nullIn.type },
      );
   }
   return { rows: stats.rows, cursorMax: stats.cursorMax, stale };
}

/** The columns a first load creates a table with, and a define: the keys in request order, then the objects' other columns. */
function writtenColumns(layout: LoadLayout): Column[] {
   return [
      ...layout.keys.map((name, i) => ({ name, type: layout.keyTypes[i] })),
      ...layout.columns
         .filter((c) => c.inStage)
         .map(({ name, type }) => ({ name, type })),
   ];
}

/** Names every table column, a bare NULL for those the objects lack: here DuckDB types it as the column (in a temp table, INTEGER) and no DEFAULT fills it. */
function insertInto(
   target: string,
   keys: readonly string[],
   columns: readonly LoadColumn[],
): string {
   const written = [
      ...keys.map((name) => ({ name, inStage: true })),
      ...columns,
   ];
   return (
      `INSERT INTO ${target} (${written.map((c) => q(c.name)).join(", ")}) ` +
      `SELECT ${written.map((c) => (c.inStage ? `__s.${q(c.name)}` : "NULL")).join(", ")}`
   );
}

/**
 * The statements that plan and apply a keyed load of the stage onto `target`.
 * `changes`, run in order, builds one row per key the load touches (new,
 * changed, and for a replace deleted), joined from the stage on plain `=`: a
 * NULL-safe join condition plans as a nested loop. A key with several stored
 * rows is changed, which collapses the copies. The stage's keys are never
 * NULL; only the delete, which must reach stored rows of a NULL key, matches
 * NULLs. Unlike `deltaStatements`' merge, by design: a repeated key keeps its
 * last row rather than failing, the stage joins on plain `=`, and a column the
 * objects lack is written NULL.
 *
 * One join over every compared column hashes a whole row of each side, so the
 * keys are settled in a pass over the keys alone and the columns are compared
 * in `groups`: one inner join each, carrying only the keys and that group's
 * columns, adding the keys it finds changed to `changes` unless already there.
 *
 * Under a `scope`, keys still match against the whole table; only a stored key
 * the stage lacks is deleted, and only its rows inside the scope.
 */
export function mergeStatements(plan: {
   target: string;
   mode: "merge" | "replace";
   keys: readonly string[];
   columns: readonly LoadColumn[];
   /** The columns each compare pass reads, together `columns` (see {@link packColumnGroups}); one pass over all of them when omitted. */
   groups?: readonly (readonly LoadColumn[])[];
   scope?: LoadLayout["scope"];
   /** A replace keeps the keys of {@link STALE}: the rows of them the stage dropped are not rows it lacks. */
   protectStale?: boolean;
}): { changes: string[]; delete: string; insert: string } {
   const { target, keys, scope } = plan;
   const on = keyJoin(keys);
   // A replace also sees the stored keys the stage lacks.
   const replace = plan.mode === "replace";
   const key = (k: string) =>
      replace ? `coalesce(__s.${q(k)}, __t.${q(k)})` : `__s.${q(k)}`;
   const status = replace
      ? "CASE WHEN count(__s.__publisher_pos) = 0 THEN 'deleted' WHEN count(__t.__publisher_present) = 0 THEN 'new' ELSE 'changed' END"
      : "CASE WHEN count(__t.__publisher_present) = 0 THEN 'new' ELSE 'changed' END";
   // The stored rows a key's delete or count reaches: all of them, or those in scope.
   const stored = `count(__t.__publisher_present)${scope ? " FILTER (WHERE __t.__publisher_scoped)" : ""}`;
   const touched = !replace
      ? "count(__t.__publisher_present) <> 1"
      : scope
        ? `(count(__s.__publisher_pos) = 0 AND ${stored} > 0) OR (count(__s.__publisher_pos) > 0 AND count(__t.__publisher_present) <> 1)`
        : "count(__s.__publisher_pos) = 0 OR count(__t.__publisher_present) <> 1";
   const keysPass =
      `CREATE TEMP TABLE ${CHANGES} AS SELECT ${keys.map((k) => `${key(k)} AS ${q(k)}`).join(", ")}, ` +
      `${status} AS __publisher_status, ${stored} AS __publisher_stored ` +
      `FROM ${STAGE} AS __s ${replace ? "FULL" : "LEFT"} JOIN ` +
      `(SELECT ${keys.map(q).join(", ")}, ${scope ? `coalesce(${inScope(scope, q(scope.name))}, FALSE) AS __publisher_scoped, ` : ""}TRUE AS __publisher_present FROM ${target}) AS __t ON ${on} ` +
      `GROUP BY ${keys.map(key).join(", ")} HAVING ${touched}`;
   const keepStale =
      replace && plan.protectStale
         ? [
              `DELETE FROM ${CHANGES} AS __c WHERE __c.__publisher_status = 'deleted' AND EXISTS (SELECT 1 FROM ${STALE} AS __x WHERE ` +
                 `${keys.map((k) => `__x.${q(k)} = __c.${q(k)}`).join(" AND ")})`,
           ]
         : [];
   // Anti joined to CHANGES so a key several groups change lands once; the keys pass already has every key stored more than once.
   const groupPass = (group: readonly LoadColumn[]) =>
      `INSERT INTO ${CHANGES} SELECT ${keys.map((k) => `__s.${q(k)}`).join(", ")}, 'changed', 1 ` +
      `FROM ${STAGE} AS __s JOIN ${target} AS __t ON ${on} WHERE (` +
      group
         .map(
            (c) =>
               `${c.inTable ? `__t.${q(c.name)}` : "NULL"} IS DISTINCT FROM ${c.inStage ? `__s.${q(c.name)}` : "NULL"}`,
         )
         .join(" OR ") +
      `) AND NOT EXISTS (SELECT 1 FROM ${CHANGES} AS __c WHERE ` +
      `${keys.map((k) => `__c.${q(k)} = __s.${q(k)}`).join(" AND ")})`;
   const passes = (plan.groups ?? [plan.columns])
      .filter((group) => group.length > 0)
      .map(groupPass);
   return {
      changes: [keysPass, ...keepStale, ...passes],
      delete:
         `DELETE FROM ${target} AS __t WHERE EXISTS (SELECT 1 FROM ${CHANGES} AS __s WHERE ` +
         `__s.__publisher_status <> 'new' AND ` +
         (scope
            ? `(__s.__publisher_status <> 'deleted' OR ${inScope(scope, `__t.${q(scope.name)}`)}) AND `
            : "") +
         `${nullSafeKeyMatch(keys.map(q), "__t", "__s")})`,
      // A SEMI JOIN, not EXISTS: with the status filter inside it DuckDB decorrelates EXISTS into a delim join that holds every column of the stage.
      insert:
         `${insertInto(target, keys, plan.columns)} ` +
         `FROM ${STAGE} AS __s SEMI JOIN (SELECT ${keys.map(q).join(", ")} FROM ${CHANGES} WHERE __publisher_status <> 'deleted') AS __c ` +
         `ON ${keys.map((k) => `__s.${q(k)} = __c.${q(k)}`).join(" AND ")}`,
   };
}

/** A column's bytes in a join's hash table when the objects do not say: a fixed-width type's, else a generous guess for text, binary and nested values. */
const FIXED_COLUMN_BYTES = 8;
const WIDE_FIXED_COLUMN_BYTES = 16;
const VARIABLE_COLUMN_BYTES = 32;
const WIDE_FIXED_TYPES = new Set(["HUGEINT", "UHUGEINT", "UUID", "INTERVAL"]);
const FIXED_WIDTH_TYPES = new Set([
   "BOOLEAN",
   ...SIGNED_INTEGERS,
   ...UNSIGNED_INTEGERS,
   "FLOAT",
   "DOUBLE",
   "DATE",
   "TIME",
   "TIMESTAMP",
   "TIMESTAMP_S",
   "TIMESTAMP_MS",
   "TIMESTAMP_NS",
   "TIMESTAMP WITH TIME ZONE",
]);

export const typeBytes = (type: string) => {
   const t = type.toUpperCase();
   if (WIDE_FIXED_TYPES.has(t)) return WIDE_FIXED_COLUMN_BYTES;
   const decimal = /^DECIMAL\((\d+)/.exec(t);
   if (decimal) {
      return Number(decimal[1]) > 18
         ? WIDE_FIXED_COLUMN_BYTES
         : FIXED_COLUMN_BYTES;
   }
   return FIXED_WIDTH_TYPES.has(t) ? FIXED_COLUMN_BYTES : VARIABLE_COLUMN_BYTES;
};

/**
 * Packs columns into the groups of {@link mergeStatements}: the keys
 * (`keyBytes` a row) ride in every group, and a group takes columns while both
 * sides of its rows (`rows × bytes × 2`), plus one more `rows` of keys for the
 * anti join, stay within `budget`. `rows` is the smaller side's, which a hash
 * join builds on; the anti join builds on the smaller of its inputs, so the
 * changes table's full size need not fit. A column over the budget on its own gets a
 * group of its own, and may spill. First fit, widest first, so the passes are
 * few; each group keeps the columns' order.
 */
export function packColumnGroups<T>(
   columns: readonly { column: T; bytes: number }[],
   keyBytes: number,
   rows: number,
   budget: number,
): T[][] {
   const fits = (bytes: number) =>
      (keyBytes + bytes) * rows * 2 + keyBytes * rows <= budget;
   const groups: { bytes: number; members: { column: T; at: number }[] }[] = [];
   const widestFirst = columns
      .map((c, at) => ({ ...c, at }))
      .sort((a, b) => b.bytes - a.bytes || a.at - b.at);
   for (const { column, bytes, at } of widestFirst) {
      const group = groups.find((g) => fits(g.bytes + bytes));
      if (group) {
         group.bytes += bytes;
         group.members.push({ column, at });
      } else {
         groups.push({ bytes, members: [{ column, at }] });
      }
   }
   return groups.map((g) =>
      g.members.sort((a, b) => a.at - b.at).map((m) => m.column),
   );
}

/**
 * Each column's bytes per stage row in the objects, by case-folded top-level
 * name, from the Parquet footers alone. A nested column sums its leaves, whose
 * `path_in_schema` begins with its name.
 */
export async function parquetRowBytes(
   session: DuckDBConnection,
   uris: readonly string[],
   names: readonly string[],
   stageRows: number,
): Promise<Map<string, number>> {
   const longestFirst = [...names].sort((a, b) => b.length - a.length);
   const perRow = new Map<string, number>();
   for (const { path, bytes } of rows(
      await runSQLBounded(
         session,
         "SELECT path_in_schema AS path, sum(total_uncompressed_size) AS bytes " +
            `FROM parquet_metadata([${quotedList(uris)}]) GROUP BY path_in_schema`,
      ),
   )) {
      const leaf = fold(String(path));
      const name = longestFirst.find(
         (n) => leaf === n || leaf.startsWith(`${n}, `),
      );
      if (name !== undefined) {
         perRow.set(
            name,
            (perRow.get(name) ?? 0) + Number(bytes) / Math.max(stageRows, 1),
         );
      }
   }
   return perRow;
}

/** The bytes both sides of a compare pass may hold: `columnGroupBudget`, else half the session's memory. */
async function compareBudget(
   session: DuckDBConnection,
   params: KeyedLoadParams,
): Promise<number> {
   return (
      params.columnGroupBudget ??
      duckDBByteSize(
         String(
            rows(
               await runSQLBounded(
                  session,
                  "SELECT current_setting('memory_limit') AS size",
               ),
            )[0].size,
         ),
      ) / 2
   );
}

/** Each column's bytes per row in a hash table: its type's width at least, since a Parquet encoding is smaller than the row a join holds. */
async function rowWidths(
   session: DuckDBConnection,
   params: KeyedLoadParams,
   layout: LoadLayout,
   stageRows: number,
): Promise<{ keyBytes: number; columnBytes: number[] }> {
   const measured = await parquetRowBytes(
      session,
      params.objects,
      [...layout.keys, ...layout.columns.map((c) => c.name)].map(fold),
      stageRows,
   );
   const width = (name: string, type: string) =>
      Math.max(measured.get(fold(name)) ?? 0, typeBytes(type));
   return {
      keyBytes: layout.keys.reduce(
         (sum, k, i) => sum + width(k, layout.keyTypes[i]),
         0,
      ),
      columnBytes: layout.columns.map((c) => width(c.name, c.type)),
   };
}

/**
 * The compared columns split into the groups of {@link mergeStatements}, each
 * sized to hold both sides of the smaller side's rows within the compare budget
 * ({@link compareBudget}).
 */
async function columnGroups(
   session: DuckDBConnection,
   params: KeyedLoadParams,
   layout: LoadLayout,
   stageRows: number,
   rowsBefore: number,
): Promise<LoadColumn[][]> {
   if (layout.columns.length < 2) return [layout.columns];
   const budget = await compareBudget(session, params);
   const { keyBytes, columnBytes } = await rowWidths(
      session,
      params,
      layout,
      stageRows,
   );
   return packColumnGroups(
      layout.columns.map((column, i) => ({ column, bytes: columnBytes[i] })),
      keyBytes,
      Math.min(stageRows, rowsBefore),
      budget,
   );
}

/** The passes a keyless compare runs: its rows' bytes over the budget, and one (with no filter) when they fit. */
export const comparePasses = (rowBytes: number, rows: number, budget: number) =>
   Math.max(1, Math.ceil((rowBytes * rows) / budget));

/** A failure after the load applied its rows, which the admin API answers as a 500 whatever the message says. */
export class PostApplyError extends Error {
   constructor(cause: unknown) {
      super(cause instanceof Error ? cause.message : String(cause), { cause });
   }
}

/** A failure after the load's rows were committed, which the admin API must not report as a load that wrote nothing. */
export class CommittedLoadError extends PostApplyError {}

/**
 * A flush of inlined rows failed, which may have written files whose reply was
 * lost (DuckLake issue 1985 then deletes them). A load's is a post-apply 500
 * unless the caller finds the files written above `fromSnapshot` missing.
 */
export class FlushOutcomeUnknownError extends PostApplyError {
   constructor(
      cause: unknown,
      /** The snapshot the load or compaction read: the floor of every file its commit or flush wrote. */
      readonly fromSnapshot: number,
      /** What the load applied before its flush (`committedAfter` is absent for a load that changed nothing); absent for a compaction, whose flush is its first step. */
      readonly outcome?: LoadOutcome,
   ) {
      super(cause);
   }
}

const afterCommit = (error: unknown): never => {
   throw new CommittedLoadError(error);
};

/** What a load will do, counted in rows before anything is written. */
interface LoadPlan {
   inserted: number;
   replaced: number;
   deleted: number;
   unchanged: number;
}

async function planKeyedLoad(
   session: DuckDBConnection,
   params: KeyedLoadParams,
   layout: LoadLayout,
   target: string,
   stageRows: number,
   rowsBefore: number,
): Promise<LoadPlan> {
   const { changes } = mergeStatements({
      target,
      mode: params.mode,
      keys: layout.keys,
      columns: layout.columns,
      groups: await columnGroups(
         session,
         params,
         layout,
         stageRows,
         rowsBefore,
      ),
      scope: layout.scope,
      protectStale: layout.cursor?.comparable,
   });
   for (const statement of changes) await session.runSQL(statement);
   const [r] = rows(
      await runSQLBounded(
         session,
         "SELECT count(*) FILTER (WHERE __publisher_status = 'new') AS inserted, " +
            "count(*) FILTER (WHERE __publisher_status = 'changed') AS replaced, " +
            "coalesce(sum(__publisher_stored) FILTER (WHERE __publisher_status = 'changed'), 0) AS changed_stored, " +
            "coalesce(sum(__publisher_stored) FILTER (WHERE __publisher_status = 'deleted'), 0) AS deleted_stored " +
            `FROM ${CHANGES}`,
      ),
   );
   const [inserted, replaced] = [Number(r.inserted), Number(r.replaced)];
   return {
      inserted,
      replaced,
      // Stored rows that leave: absent keys, and the copies beyond one of a key rewritten.
      deleted: Number(r.changed_stored) - replaced + Number(r.deleted_stored),
      unchanged: stageRows - inserted - replaced,
   };
}

/** A keyless replace as multisets (an edit is one deleted and one inserted), compared in hash shares to bound memory; an empty side needs no compare. */
async function planKeylessLoad(
   session: DuckDBConnection,
   params: KeyedLoadParams,
   layout: LoadLayout,
   target: string,
   stageRows: number,
   rowsBefore: number,
): Promise<LoadPlan> {
   if (stageRows === 0) {
      return { inserted: 0, replaced: 0, deleted: rowsBefore, unchanged: 0 };
   }
   if (rowsBefore === 0) {
      return { inserted: stageRows, replaced: 0, deleted: 0, unchanged: 0 };
   }
   const { columnBytes } = await rowWidths(session, params, layout, stageRows);
   const passes = comparePasses(
      columnBytes.reduce((sum, bytes) => sum + bytes, 0),
      stageRows + rowsBefore,
      await compareBudget(session, params),
   );
   const names = layout.columns.map((c) => q(c.name)).join(", ");
   const side = (from: string, has: (c: LoadColumn) => boolean, sign: number) =>
      `SELECT ${layout.columns.map((c) => (has(c) ? q(c.name) : `NULL AS ${q(c.name)}`)).join(", ")}, ${sign} AS __publisher_side FROM ${from}`;
   let inserted = 0;
   let deleted = 0;
   for (let pass = 0; pass < passes; pass++) {
      // The share is taken over the union's columns, not each side's: hash() depends on the physical type, which the two sides may type differently.
      const share =
         passes > 1 ? `WHERE hash(${names}) % ${passes} = ${pass} ` : "";
      const [r] = rows(
         await runSQLBounded(
            session,
            "SELECT coalesce(sum(greatest(net, 0)), 0) AS inserted, coalesce(sum(greatest(-net, 0)), 0) AS deleted FROM " +
               `(SELECT ${names}, sum(__publisher_side) AS net FROM (` +
               `${side(STAGE, (c) => c.inStage, 1)} UNION ALL ${side(target, (c) => c.inTable, -1)}` +
               `) ${share}GROUP BY ALL HAVING sum(__publisher_side) <> 0)`,
         ),
      );
      inserted += Number(r.inserted);
      deleted += Number(r.deleted);
   }
   return { inserted, replaced: 0, deleted, unchanged: stageRows - inserted };
}

interface KeyedLoadParams {
   destinationName: string;
   destinationConnection: ApiConnection;
   schemaName: string;
   tableName: string;
   /** The commit's message; `load <schema>.<table>` when absent. */
   commitMessage?: string;
   mode: "merge" | "replace";
   /** Empty for a keyless replace. */
   key: string[];
   objects: string[];
   cursor?: string;
   /** The most rows the load may delete; absent is 0, for a merge as for a replace. */
   maxDeletedRows?: number;
   /** The most rows a merge may rewrite; absent is no limit. */
   maxReplacedRows?: number;
   missingColumns?: "write_null" | "refuse";
   /** A keyed replace only. */
   scope?: { column: string; values: string[] };
   /** The snapshot's author; {@link LOAD_COMMIT_AUTHOR} when absent. */
   author?: string;
   /** The load's identity, recorded in the snapshot it commits. */
   record: Pick<LoadRecord, "id" | "table" | "keyDigest" | "requestDigest">;
   /** The live table was made by a define (its creating snapshot says so): while it holds no row, the load takes the objects' own layout, as a first load does. */
   defined?: boolean;
   /** Throws when the caller's exclusion on the table is gone; called right before the commit. */
   assertLockHeld: () => Promise<void>;
   /** Internal: the bytes both sides of a compare pass may hold, in place of half the session's memory limit; tests set it small to force several passes. */
   columnGroupBudget?: number;
}

/**
 * Applies Parquet objects to a table of a DuckLake destination by key,
 * leaving every row they do not change as it is: a retry after a commit finds
 * nothing to do and writes nothing.
 *
 * - `merge` upserts by `key`; `replace` makes the table equal to the objects,
 *   by `key` (among the rows in `scope`, when given), or as a whole table when
 *   it has none. Either mode is refused when it would delete more rows than
 *   `maxDeletedRows` (0 when absent), and a merge when it would rewrite more
 *   than `maxReplacedRows`.
 * - With a `cursor`, a staged row older than its key's stored row is dropped.
 * - The objects are read once into a stage that keeps the latest row of a
 *   key; they are checked against the table's columns (see {@link loadLayout}).
 * - Everything that reads the table (its columns, the plan, the counts, the
 *   delete limit) runs inside the one transaction (one snapshot) that writes
 *   it, so DuckLake's commit-time check refuses a load whose table another
 *   replica replaced or dropped meanwhile. The caller's lock is confirmed
 *   before the commit; a load that changes nothing commits nothing.
 * - The caller holds the table's exclusion and the load slot: DuckLake checks
 *   a commit's conflicts per table, not per key, so it would let two loads of
 *   one new key both commit.
 */
export async function mergeStorageTable(
   params: KeyedLoadParams,
): Promise<LoadOutcome> {
   return withLoadSession(
      { ...params, purpose: "load", uris: params.objects },
      (session) => mergeIntoTable(session, params),
   );
}

/** {@link mergeStorageTable} on a session that has the destination attached; a test seam, as {@link writeTableAs} is. */
export async function mergeIntoTable(
   session: IsolatedSessionConnection,
   params: KeyedLoadParams,
): Promise<LoadOutcome> {
   const { destinationName, schemaName, tableName } = params;
   // The keyless delete and a merge's plan do not bound themselves to a scope, so an unvalidated one must not reach them.
   if (params.scope && (params.mode !== "replace" || params.key.length === 0)) {
      throw new Error("A scope applies only to a keyed replace.");
   }
   await session.runSQL("SET ducklake_default_data_inlining_row_limit = 0");
   await pinSessionToUTC(session);
   const target = [destinationName, schemaName, tableName].map(q).join(".");
   const stage = await createStage(session, params.objects);
   const outcome = await inTransaction(
      session,
      target,
      () => planAndApply(session, params, target, stage),
      "Failed to roll back a table load",
      (applied) => applied.committedAfter,
   );
   await flushInlinedRows(
      session,
      destinationName,
      schemaName,
      tableName,
   ).catch((error: unknown) => {
      // A load that changed nothing committed nothing, but its flush may have written files.
      throw new FlushOutcomeUnknownError(
         error,
         (outcome.committedAfter ?? outcome.readAt)!,
         outcome,
      );
   });
   return outcome;
}

/**
 * Creates a table empty, with the columns a first load of `objects` would
 * create, from the objects' footers alone: no row is read or written. The
 * snapshot carries a define record, which makes a load into the table, while it
 * is still empty, take the objects' own layout rather than meet this one. A
 * table that exists is a {@link ConflictError}. The caller holds the table's
 * lock; no load slot is needed, as nothing is written.
 */
export async function defineStorageTable(params: {
   destinationName: string;
   destinationConnection: ApiConnection;
   schemaName: string;
   tableName: string;
   key: string[];
   objects: string[];
   /** Throws when the caller's exclusion on the table is gone; called right before the commit. */
   assertLockHeld: () => Promise<void>;
}): Promise<void> {
   return withLoadSession(
      { ...params, purpose: "load", uris: params.objects },
      (session) => createEmptyTable(session, params),
   );
}

/** {@link defineStorageTable} on a session that has the destination attached; a test seam. */
export async function createEmptyTable(
   session: IsolatedSessionConnection,
   params: {
      destinationName: string;
      schemaName: string;
      tableName: string;
      key: readonly string[];
      objects: readonly string[];
      assertLockHeld: () => Promise<void>;
   },
): Promise<void> {
   const { destinationName, schemaName, tableName, objects } = params;
   const target = [destinationName, schemaName, tableName].map(q).join(".");
   let source: { columns: string[]; nullTyped: string[] };
   let described: Column[];
   try {
      source = await readObjectColumns(session, objects);
      described = await describeColumns(
         session,
         `SELECT ${source.columns.map(q).join(", ")} FROM ${readObjectsByName(objects)}`,
      );
   } catch (error) {
      throw objectUnreadable(error, objects) ?? error;
   }
   const layout = loadLayout(params, described, null, source.nullTyped);
   try {
      await inTransaction(
         session,
         target,
         async () => {
            await session.runSQL(
               `CREATE TABLE ${target} (${writtenColumns(layout)
                  .map((c) => `${q(c.name)} ${c.type}`)
                  .join(", ")})`,
            );
            await setCommitRecord(
               session,
               destinationName,
               `define ${schemaName}.${tableName}`,
               { publisherTable: 1, kind: "define" },
            );
            const snapshot = await currentSnapshot(session, destinationName);
            await params.assertLockHeld();
            return snapshot;
         },
         "Failed to roll back a table define",
         (snapshot) => snapshot,
      );
   } catch (error) {
      if (lostCreateRace(error)) {
         throw tableAlreadyExists(destinationName, schemaName, tableName);
      }
      throw error;
   }
}

/**
 * Flushes the rows a table holds inlined in the catalog database. A replayed
 * load runs it, since the retry it answers may follow a load that committed
 * and failed before its own flush.
 */
export async function flushCommittedLoad(params: {
   destinationName: string;
   destinationConnection: ApiConnection;
   schemaName: string;
   tableName: string;
   /** Throws when the caller's exclusion on the table is gone; called before the flush writes. */
   assertLockHeld: () => Promise<void>;
}): Promise<void> {
   return withLoadSession({ ...params, purpose: "load", uris: [] }, (session) =>
      params
         .assertLockHeld()
         .then(() =>
            flushInlinedRows(
               session,
               params.destinationName,
               params.schemaName,
               params.tableName,
            ),
         )
         .catch(afterCommit),
   );
}

async function currentSnapshot(
   session: DuckDBConnection,
   destinationName: string,
): Promise<number> {
   const [snapshot] = rows(
      await runInternalSQL(
         session,
         `SELECT id FROM ${q(destinationName)}.current_snapshot()`,
      ),
   );
   return Number(snapshot.id);
}

/** The message a compaction's snapshots carry, which with no record is how a reader finds them; the names are folded as the engine folds them, so a spelling of the table finds the compaction sent under another. */
export const compactionMessage = (schema: string, table: string) =>
   `compact ${fold(schema)}.${fold(table)}`;

/** DuckLake merges every group in one call unless capped, and a cap counts the files the merge creates; 8 keeps one call's merge (and the table lock it holds) short, and the caller repeats until a call merges nothing. */
const MAX_COMPACTED_FILES = 8;

/** What a compaction did: the files each step processed. */
export interface CompactionResult {
   filesRewritten: number;
   filesMerged: number;
}

/**
 * Compacts one table: flushes the rows it holds inlined in the catalog
 * database, rewrites the data files whose deletes pass DuckLake's threshold,
 * then merges adjacent small files. Each step that changes the table commits as
 * `publisher-admin` with the message `compact <schema>.<table>`, names in lower case, and no record,
 * so no load reader matches it. The caller holds the table's lock.
 */
export async function compactStorageTable(params: {
   destinationName: string;
   destinationConnection: ApiConnection;
   schemaName: string;
   tableName: string;
   /** Throws when the caller's exclusion on the table is gone; called before the flush and before each commit. */
   assertLockHeld: () => Promise<void>;
}): Promise<CompactionResult> {
   return withLoadSession(
      { ...params, purpose: "compact", uris: [] },
      (session) => compactTable(session, params),
   );
}

/** {@link compactStorageTable} on a session that has the destination attached; a test seam, as {@link writeTableAs} is. */
export async function compactTable(
   session: IsolatedSessionConnection,
   params: {
      destinationName: string;
      schemaName: string;
      tableName: string;
      assertLockHeld: () => Promise<void>;
   },
): Promise<CompactionResult> {
   const { destinationName, schemaName, tableName } = params;
   const target = [destinationName, schemaName, tableName].map(q).join(".");
   await params.assertLockHeld();
   const snapshotBefore = await currentSnapshot(session, destinationName);
   // Nothing has committed yet, so a failed flush is no post-commit failure, but its files may have been written and lost.
   await flushInlinedRows(
      session,
      destinationName,
      schemaName,
      tableName,
   ).catch((error: unknown) => {
      throw new FlushOutcomeUnknownError(error, snapshotBefore);
   });
   // A merge does not see the files a rewrite made in its own transaction, so each step commits on its own and one call leaves nothing for the next.
   const step = (fn: string, options = "") =>
      inTransaction(
         session,
         target,
         async () => {
            // Read whole: a limit would fail a step that already ran.
            const files = rows(
               await session.runSQL(
                  `CALL ${fn}('${escapeSQL(destinationName)}', '${escapeSQL(tableName)}', schema => '${escapeSQL(schemaName)}'${options})`,
                  { rowLimit: Number.MAX_SAFE_INTEGER },
               ),
            ).reduce((n, row) => n + Number(row.files_processed ?? 0), 0);
            // A step that changed nothing commits nothing.
            if (files === 0) return { files };
            await setCommitRecord(
               session,
               destinationName,
               compactionMessage(schemaName, tableName),
            );
            const committedAfter = await currentSnapshot(
               session,
               destinationName,
            );
            await params.assertLockHeld();
            return { files, committedAfter };
         },
         "Failed to roll back a table compaction",
         (done) => done.committedAfter,
      ).then((done) => done.files);
   const filesRewritten = await step("ducklake_rewrite_data_files");
   const filesMerged = await step(
      "ducklake_merge_adjacent_files",
      `, max_compacted_files => ${MAX_COMPACTED_FILES}`,
   );
   return { filesRewritten, filesMerged };
}

/**
 * Whether storage still holds every one of `paths`, by one `read_blob` of their
 * sizes: a HEAD request per object, never a read of its bytes. A path that is
 * not there is `"missing"`; a store that cannot say (a 403, a 5xx, a timeout)
 * throws, since neither answer is then proven.
 */
export async function filesPresent(
   session: DuckDBConnection,
   paths: readonly string[],
): Promise<"present" | "missing"> {
   // A hung store otherwise holds the table lock for minutes (4 attempts of 30 s).
   await session.runSQL("SET http_timeout = 10");
   await session.runSQL("SET http_retries = 1");
   try {
      const sizes = rows(
         await runSQLBounded(
            session,
            `SELECT size FROM read_blob([${quotedList(paths)}])`,
         ),
      );
      // A local path that does not exist yields no row, where storage answers 404.
      return sizes.length < paths.length ? "missing" : "present";
   } catch (error) {
      if (error instanceof Error && readerFault(error, paths) === "missing") {
         return "missing";
      }
      throw error;
   } finally {
      // The session is discarded next, so a failed reset must not hide the check's own answer.
      await session.runSQL("RESET http_timeout").catch(() => undefined);
      await session.runSQL("RESET http_retries").catch(() => undefined);
   }
}

/**
 * `filesPresent` for files named by their catalog metadata path, which is
 * relative to the data path or absolute: they are resolved against the table's
 * live files (`ducklake_list_files`, data and delete columns only; its other
 * columns carry encryption keys), matching the whole path or its tail after a
 * separator. Both sides are compared with `\` read as `/`: DuckLake joins a
 * local path on Windows with `\`, so a live file there reads
 * `D:\lake\s\t\ducklake-….parquet`.
 */
export async function checkTableFiles(
   session: DuckDBConnection,
   params: {
      destinationName: string;
      schemaName: string;
      tableName: string;
      files: readonly { path: string }[];
   },
): Promise<"present" | "missing"> {
   const wanted = params.files.map((file) => `('${escapeSQL(file.path)}')`);
   const resolved = rows(
      await runSQLBounded(
         session,
         `SELECT v.w AS w, l.p AS p FROM (VALUES ${wanted.join(", ")}) v(w) LEFT JOIN ` +
            `(SELECT DISTINCT unnest([data_file, delete_file]) AS p FROM ` +
            `ducklake_list_files('${escapeSQL(params.destinationName)}', '${escapeSQL(params.tableName)}', schema => '${escapeSQL(params.schemaName)}')) l ` +
            `ON l.p IS NOT NULL AND (l.p = v.w OR ends_with(` +
            `replace(l.p, '\\', '/'), '/' || replace(v.w, '\\', '/')))`,
      ),
   );
   // A path that resolves to no live file is no proof either way, so the check cannot be made.
   const unresolved = [
      ...new Set(resolved.filter((row) => row.p == null).map((r) => r.w)),
   ];
   if (unresolved.length > 0) {
      throw new Error(
         `Could not resolve ${unresolved.length} of the committed files to a live file of the table: ${unresolved.join(", ")}`,
      );
   }
   return filesPresent(session, [...new Set(resolved.map((r) => String(r.p)))]);
}

/**
 * Whether the files a commit wrote (as `readFilesSince` lists them) are all in
 * storage, checked in a fresh load session since the one that committed is gone.
 * A check that cannot be made is a failure after a commit.
 */
export async function checkFilesPresent(params: {
   destinationName: string;
   destinationConnection: ApiConnection;
   schemaName: string;
   tableName: string;
   files: readonly { path: string }[];
}): Promise<"present" | "missing"> {
   if (params.files.length === 0) return "present";
   return withLoadSession({ ...params, purpose: "load", uris: [] }, (session) =>
      checkTableFiles(session, params).catch(afterCommit),
   );
}

/** The name DuckLake gives every data and delete file it writes, after a `/` or, locally on Windows, a `\`. */
const DUCKLAKE_FILE = /(?:^|[\\/])ducklake-[0-9a-f-]+(?:-delete)?\.parquet$/;

/**
 * A read of the table that found one of its own files gone from storage: a
 * missing DuckLake-named file the request's `objects` do not name (those are
 * 422s, read once into the stage). A 404 that names no such file, and a failed
 * COMMIT whatever its cause says, are not. The table is then broken until it is
 * rebuilt.
 */
export function tableFileMissing(
   error: unknown,
   objects: readonly string[],
): boolean {
   if (
      !(error instanceof Error) ||
      error instanceof CommitOutcomeUnknownError
   ) {
      return false;
   }
   const said = error.message.split(ECHOED_SQL)[0];
   if (objects.some((uri) => said.includes(uri))) return false;
   // DuckDB quotes a path with double quotes locally and single quotes over HTTP.
   const named = [...said.matchAll(/(["'])([^"']+\.parquet)\1/g)]
      .map((m) => m[2])
      .filter((path) => DUCKLAKE_FILE.test(path));
   return named.length > 0 && readerFault(error, named) === "missing";
}

/** Defense in depth: DuckDB's NOT NULL refusal as the load's own, should a NULL get past the staged-row check. */
export function notNullViolation(error: unknown): LoadRefusalError | null {
   // DuckDB spells it `<table>.<column>`, unquoted; a table name has no dot and a column name may.
   const failed =
      error instanceof Error &&
      /NOT NULL constraint failed: [^.\n]*\.([^\n]+)/.exec(error.message);
   if (!failed) return null;
   const column = failed[1];
   return contractRefusal(
      "not_null",
      column,
      `Column '${column}' is NOT NULL in the table and the load would write a NULL into it.`,
   );
}

/** Reads the table, plans the load against it, refuses a replace past its guard, and writes what changes: the body of the load's transaction. */
async function planAndApply(
   session: DuckDBConnection,
   params: KeyedLoadParams,
   target: string,
   stage: {
      columns: readonly Column[];
      nullTyped: readonly string[];
      partial: readonly string[];
   },
): Promise<LoadOutcome> {
   const present =
      rows(
         await runSQLBounded(
            session,
            `SELECT 1 FROM duckdb_tables() WHERE database_name = '${escapeSQL(params.destinationName)}' ` +
               `AND lower(schema_name) = lower('${escapeSQL(params.schemaName)}') AND lower(table_name) = lower('${escapeSQL(params.tableName)}')`,
         ),
      ).length > 0;
   const tableColumns = present ? await describeColumns(session, target) : null;
   const rowsBefore = present
      ? Number(
           rows(
              await runSQLBounded(
                 session,
                 `SELECT count(*) AS n FROM ${target}`,
              ),
           )[0].n,
        )
      : 0;
   // An empty table a define made is no contract yet: it is replaced as an absent one is created.
   const defined = present && !!params.defined && rowsBefore === 0;
   const exists = present && !defined;
   const layout = loadLayout(
      params,
      stage.columns,
      exists ? tableColumns : null,
      stage.nullTyped,
      stage.partial,
   );
   const stats = await settleStage(session, layout, exists ? target : null);
   const plan: LoadPlan = !exists
      ? { inserted: stats.rows, replaced: 0, deleted: 0, unchanged: 0 }
      : params.key.length > 0
        ? await planKeyedLoad(
             session,
             params,
             layout,
             target,
             stats.rows,
             rowsBefore,
          )
        : await planKeylessLoad(
             session,
             params,
             layout,
             target,
             stats.rows,
             rowsBefore,
          );
   if (plan.deleted > (params.maxDeletedRows ?? 0)) {
      throw new LoadRefusalError(
         "LOAD_DELETE_LIMIT_EXCEEDED",
         `The load would delete ${plan.deleted} of the table's ${rowsBefore} rows, more than maxDeletedRows (${params.maxDeletedRows ?? 0}).`,
         {
            wouldDelete: plan.deleted,
            rowsBefore,
            maxDeletedRows: params.maxDeletedRows ?? 0,
         },
      );
   }
   if (
      params.maxReplacedRows !== undefined &&
      plan.replaced > params.maxReplacedRows
   ) {
      throw new LoadRefusalError(
         "LOAD_REPLACE_LIMIT_EXCEEDED",
         `The load would rewrite ${plan.replaced} rows, more than maxReplacedRows (${params.maxReplacedRows}).`,
         {
            wouldReplace: plan.replaced,
            maxReplacedRows: params.maxReplacedRows,
         },
      );
   }
   const result: LoadResult = {
      rowsInserted: plan.inserted,
      rowsReplaced: plan.replaced,
      rowsUnchanged: plan.unchanged,
      rowsDeleted: plan.deleted,
      rowsStale: stats.stale,
      rowCount: rowsBefore + plan.inserted - plan.deleted,
      cursorMax: stats.cursorMax,
      ...(layout.cursor?.type ? { cursorType: layout.cursor.type } : {}),
   };
   const changesRows = plan.inserted + plan.replaced + plan.deleted > 0;
   const writes = defined
      ? stats.rows > 0 || !sameColumns(tableColumns!, writtenColumns(layout))
      : !exists ||
        changesRows ||
        layout.added.length > 0 ||
        layout.retyped.length > 0;
   if (writes) {
      // `layout.added` is empty for a table the load creates, which writes every column.
      const written: LoadResult = {
         ...result,
         columnsAdded: (exists ? layout.added : writtenColumns(layout)).map(
            (c) => c.name,
         ),
         columnsWidened: layout.retyped.map((c) => c.name),
      };
      return {
         result: written,
         committedAfter: await applyLoad(
            session,
            params,
            layout,
            target,
            { exists, replacesDefined: defined, changesRows },
            written,
         ),
      };
   }
   return {
      result,
      readAt: await currentSnapshot(session, params.destinationName),
   };
}

const sameColumns = (a: readonly Column[], b: readonly Column[]) =>
   a.length === b.length &&
   a.every((c, i) => c.name === b[i].name && c.type === b[i].type);

/** What the plan decided about the table: whether it holds this layout, whether a define's empty table is replaced, and whether rows change. */
interface ApplyShape {
   exists: boolean;
   replacesDefined: boolean;
   changesRows: boolean;
}

/**
 * Writes the stage to the table inside the load's transaction: the new and
 * widened columns, then, when rows change, the stale rows deleted and the new and
 * changed rows inserted, and the commit message and record set. Answers the
 * snapshot id the transaction reads, which the commit lands above.
 */
async function applyLoad(
   session: DuckDBConnection,
   params: KeyedLoadParams,
   layout: LoadLayout,
   target: string,
   { exists, replacesDefined, changesRows }: ApplyShape,
   result: LoadResult,
): Promise<number> {
   const keyed = params.key.length > 0;
   const statements = keyed
      ? mergeStatements({
           target,
           mode: params.mode,
           keys: layout.keys,
           columns: layout.columns,
           scope: layout.scope,
        })
      : {
           delete: `DELETE FROM ${target}`,
           insert: `${insertInto(target, [], layout.columns)} FROM ${STAGE} AS __s`,
        };
   const message =
      params.commitMessage ?? `load ${params.schemaName}.${params.tableName}`;
   if (!exists) {
      const columns = writtenColumns(layout).map((c) => q(c.name));
      const create = replacesDefined
         ? "CREATE OR REPLACE TABLE"
         : "CREATE TABLE";
      await session.runSQL(
         `${create} ${target} AS SELECT ${columns.join(", ")} FROM ${STAGE}`,
      );
   } else {
      for (const column of layout.added) {
         await session.runSQL(
            `ALTER TABLE ${target} ADD COLUMN ${q(column.name)} ${column.type}`,
         );
      }
      // DuckLake records a widening as metadata: files already written keep their type and read back cast.
      for (const column of layout.retyped) {
         await session
            .runSQL(
               `ALTER TABLE ${target} ALTER COLUMN ${q(column.name)} SET TYPE ${column.type}`,
            )
            .catch((error: unknown) => {
               if (
                  error instanceof Error &&
                  /Cannot change type of column/.test(error.message)
               ) {
                  throw contractRefusal(
                     "type_change",
                     column.name,
                     `Column '${column.name}' cannot be widened to ${column.type}.`,
                     { loadType: column.type },
                  );
               }
               throw error;
            });
      }
      if (changesRows) {
         await session.runSQL(statements.delete);
         await session.runSQL(statements.insert).catch((error: unknown) => {
            throw notNullViolation(error) ?? error;
         });
      }
   }
   const record: LoadRecord = {
      publisherLoad: 1,
      ...params.record,
      mode: params.mode,
      result,
   };
   await setCommitRecord(
      session,
      params.destinationName,
      message,
      record,
      params.author,
   );
   const snapshot = await currentSnapshot(session, params.destinationName);
   await params.assertLockHeld();
   return snapshot;
}
