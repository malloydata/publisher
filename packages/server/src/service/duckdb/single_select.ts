// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBInstance } from "@duckdb/node-api";
import { BadRequestError, ServiceUnavailableError } from "../../errors";
import { logger } from "../../logger";
import { DUCKDB_FATAL_ERROR, fatalErrorType } from "../../duckdb_fatal";
import { registerHeldDuckDBInstance } from "./duckdb_instance_caps";
import { introspectionIn } from "./duckdb_introspection";

/**
 * Raw SQL on a managed DuckLake connection (`Connection.managed`) runs only when
 * it is exactly one SELECT. The connection view is read-only, but a session that
 * accepts arbitrary statements can create a secret or `SET` its configuration.
 * One SELECT can do neither, so it can be no worse than a model's query, whose
 * `sql()` sources the compiler already places inside a subquery. It is not a read
 * boundary: a SELECT still reads whatever the session's secrets, catalog role and
 * filesystem reach, so the storage secret's `SCOPE` is what keeps it to
 * the prefixes of the schemas the view may read.
 *
 * Classified by DuckDB's own parser, the same engine the statement runs on:
 * `json_serialize_sql` serializes SELECT statements only, and answers one entry
 * per statement. It parses without binding, so it needs no catalog. Anything it
 * cannot classify is refused.
 */
let parser: Promise<DuckDBInstance> | undefined;

/** The parser instance's `memory_limit`. */
const PARSER_MEMORY_LIMIT = "64MB";

// Defined beside the string-literal helpers that must write around it.
import { DUCKDB_STATEMENT_SEPARATOR } from "../core/quoting";
export { DUCKDB_STATEMENT_SEPARATOR };

/** Whether the connector would split `sql` into more than one statement. */
export function containsStatementSeparator(sql: string): boolean {
   return sql.includes(DUCKDB_STATEMENT_SEPARATOR);
}

function parserInstance(): Promise<DuckDBInstance> {
   if (!parser) {
      parser = DuckDBInstance.create(":memory:", {
         threads: "1",
         async_threads: "1",
         // It parses, and holds nothing: a small cap, counted in the memory
         // budget's sum (duckdb_instance_caps.ts) like every held instance.
         memory_limit: PARSER_MEMORY_LIMIT,
         enable_external_access: "false",
      })
         .then((instance) => {
            registerHeldDuckDBInstance(instance, PARSER_MEMORY_LIMIT);
            return instance;
         })
         .catch((error) => {
            parser = undefined;
            throw error;
         });
   }
   return parser;
}

/**
 * Drop the cached parser after a fatal DuckDB error so the next parse builds a
 * new one. It never marks liveness: this parses caller SQL, and one bad
 * statement must not restart the pod.
 */
function resetParserOnFatal(
   error: unknown,
   instance: Promise<DuckDBInstance>,
): void {
   if (!(error instanceof Error) || !DUCKDB_FATAL_ERROR.test(error.message)) {
      return;
   }
   // Concurrent parses on the same dead instance reset and log it once.
   if (parser !== instance) return;
   parser = undefined;
   // Never closed here: closeSync under a parse still inside connect() frees the database under a threadpool worker (exit 139), and the instance holds no thread.
   logger.warn("The SQL parser's DuckDB instance was invalidated; resetting", {
      code: "duckdb_parser_invalidated",
      fatalType: fatalErrorType(error),
   });
}

/** The query nodes that only read, as DuckDB's serialized parse types them. */
const READ_NODES: ReadonlySet<string> = new Set([
   "SELECT_NODE",
   "SET_OPERATION_NODE",
   "RECURSIVE_CTE_NODE",
   "CTE_NODE",
]);

/**
 * The type of the first query node in a serialized parse that is not one of
 * {@link READ_NODES} (`INSERT_QUERY_NODE`, `COPY_QUERY_NODE`, or a kind a
 * later DuckDB adds), or undefined.
 */
function writeNodeIn(node: unknown): string | undefined {
   if (node === null || typeof node !== "object") return undefined;
   const { type } = node as { type?: unknown };
   if (
      typeof type === "string" &&
      type.endsWith("_NODE") &&
      !READ_NODES.has(type)
   ) {
      return type;
   }
   for (const child of Object.values(node)) {
      const found = writeNodeIn(child);
      if (found) return found;
   }
   return undefined;
}

/**
 * DuckDB's own parse of `sql`, by `json_serialize_sql`: the statements when
 * all are SELECTs that only read, else the error and its type (`parser` for
 * SQL that does not parse, `not implemented` for a statement kind it does not
 * serialize). DuckDB 2.0 parses and serializes a CTE that writes (`WITH x AS
 * (INSERT … RETURNING *) SELECT …`, or `COPY … TO`), which 1.5 refused as a
 * parser error; it is one here still, so no caller takes it for a read.
 */
export async function serializeSQL(sql: string): Promise<{
   error?: boolean;
   errorType?: string;
   errorMessage?: string;
   statements?: unknown[];
}> {
   const instance = parserInstance();
   const connection = await (await instance).connect();
   try {
      const prepared = await connection.prepare(
         "SELECT json_serialize_sql($1::VARCHAR) AS j",
      );
      prepared.bindVarchar(1, sql);
      const rows = await (await prepared.run()).getRowObjectsJson();
      const parsed = JSON.parse(String(rows[0]?.j)) as {
         error?: boolean;
         error_type?: string;
         error_message?: string;
         statements?: unknown[];
      };
      const write = writeNodeIn(parsed.statements);
      if (write) {
         return {
            error: true,
            errorType: "parser",
            errorMessage: `A CTE needs a SELECT, and one here holds a ${write}`,
         };
      }
      return {
         error: parsed.error,
         errorType: parsed.error_type,
         errorMessage: parsed.error_message,
         statements: parsed.statements,
      };
   } catch (error) {
      resetParserOnFatal(error, instance);
      throw error;
   } finally {
      connection.closeSync();
   }
}

/**
 * How many statements DuckDB's own parser reads in `sql` (of any kind), or
 * undefined when it does not parse. Rejects with a 503 when the parser ran out
 * of memory, which says nothing of `sql`.
 */
export async function countStatements(
   sql: string,
): Promise<number | undefined> {
   const instance = parserInstance();
   const connection = await (await instance).connect();
   try {
      return (await connection.extractStatements(sql)).count;
   } catch (error) {
      resetParserOnFatal(error, instance);
      if (isOutOfMemory(error)) throw parserOutOfMemory(error);
      return undefined;
   } finally {
      connection.closeSync();
   }
}

/** What {@link serializeSQL} reads in a text. */
export type ParsedSQL = Awaited<ReturnType<typeof serializeSQL>>;

/**
 * {@link serializeSQL} for a check whose answer is the parse: a parse that ran
 * out of the parser instance's memory says nothing of `sql`, so it is a 503 to
 * retry. DuckDB reports it as the parse's error or throws it.
 */
export async function judgeSQL(sql: string): Promise<ParsedSQL> {
   let cause: unknown;
   try {
      const parsed = await serializeSQL(sql);
      if (parsed.errorType !== "out of memory") return parsed;
   } catch (error) {
      if (!isOutOfMemory(error)) throw error;
      cause = error;
   }
   throw parserOutOfMemory(cause);
}

function isOutOfMemory(error: unknown): boolean {
   return /^Out of Memory Error/.test((error as Error)?.message);
}

/** The 503 of a check whose parse ran out of the parser instance's memory. */
function parserOutOfMemory(cause: unknown): ServiceUnavailableError {
   return new ServiceUnavailableError(
      "The server could not check a SQL statement: its SQL parser had no " +
         "memory left for it. Retry shortly; if it keeps failing, the " +
         "statement is too large to check.",
      { cause },
   );
}

/** How many SELECT statements `sql` holds, or why it is not only SELECTs. */
export async function classifySelect(
   sql: string,
): Promise<{ selects: number } | { refused: string }> {
   const parsed = await judgeSQL(sql);
   if (parsed.error) {
      return { refused: parsed.errorMessage ?? "it could not be parsed" };
   }
   return { selects: parsed.statements?.length ?? 0 };
}

/**
 * Throws a 400 (a 503 when it could not be parsed for lack of memory,
 * {@link judgeSQL}) unless `sql` is exactly one SELECT that names no refused name
 * (duckdb_introspection.ts): an introspection function or view, a DuckLake
 * metadata catalog, a name the lockdown gate refuses, or an attached
 * database's Postgres system schema.
 *
 * The text is judged as the connector will run it: SQL that spells the
 * connector's statement separator ({@link DUCKDB_STATEMENT_SEPARATOR}) is
 * refused outright, because the connector would run what follows it as a
 * separate statement that DuckDB's parser, here, reads as a comment.
 */
export async function assertSingleSelect(
   connectionName: string,
   sql: string,
   kind:
      | "managed database"
      | "locked-down DuckDB connection" = "managed database",
): Promise<void> {
   if (containsStatementSeparator(sql)) {
      throw new BadRequestError(
         `'${connectionName}' is a ${kind}: raw SQL on it runs only as a single SELECT, ` +
            `and it contains the DuckDB connector's statement separator comment, ` +
            `which the connector splits into separate statements wherever it appears ` +
            `(in a comment or a string literal too).`,
      );
   }
   const verdict = await classifySelect(sql);
   if ("selects" in verdict && verdict.selects === 1) {
      const name = introspectionIn(sql, (await judgeSQL(sql)).statements);
      if (name === undefined) return;
      throw new BadRequestError(
         `'${connectionName}' is a ${kind}: raw SQL on it may not name '${name}', ` +
            `because Publisher's DuckDB connections do not expose catalog and ` +
            `settings introspection, logging, profiling, SQL run from text, ` +
            `or an attached database beyond its tables, to SQL.`,
      );
   }
   const why =
      "refused" in verdict
         ? "it is not a SELECT"
         : verdict.selects === 0
           ? "it holds no statement"
           : `it holds ${verdict.selects} statements`;
   throw new BadRequestError(
      `'${connectionName}' is a ${kind}: raw SQL on it runs only as a single SELECT, and ${why}.`,
   );
}
