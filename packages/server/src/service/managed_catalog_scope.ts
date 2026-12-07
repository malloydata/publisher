// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What SQL on a `managed` DuckLake connection may name: the catalog's own
 * `main` schema and the schemas its config lists in `readableSchemas`
 * ({@link managedSchemas}), and nothing else.
 *
 * A managed connection's storage secret and file allowlist reach only those
 * schemas' files (dialects/ducklake_catalog.ts, `storageSecretScope`), but DuckLake
 * answers a good deal without opening a file: a table's columns and types, its
 * row count, unfiltered min and max from file statistics, the catalog listing,
 * and every row of a table small enough that the catalog keeps it inline. When
 * the catalog is also a storage destination, the other schemas hold stored
 * copies of other models' sources, with no gate of this model's. So author and
 * caller SQL on a managed connection is held, before it runs, to references
 * this module can place in an allowed schema:
 *
 * - a table as `t`, `main.t`, `<alias>.t` or `<alias>.main.t`, or as `s.t` or
 *   `<alias>.s.t` for a readable schema `s` (case-insensitive, as DuckDB
 *   resolves names), whose name is a plain table name
 *   ({@link isPlainTableName}). A name the allowed schema lacks falls through
 *   the search path, however it is qualified: to DuckDB's own catalog views
 *   (every one starts with a {@link SYSTEM_RELATION_PREFIXES} prefix), or to a
 *   replacement scan that reads a file. A two-part name whose first part is
 *   the alias reaches the catalog's default schema, `main`; DuckDB refuses it
 *   as ambiguous should a schema of that name exist.
 * - no `DESCRIBE`, `SHOW` or `SUMMARIZE`;
 * - a table function only from {@link ALLOWED_TABLE_FUNCTIONS};
 * - no function call qualified with a catalog or a schema other than DuckDB's
 *   own `main`, and no function that reads the catalog ({@link isCatalogFunction}).
 *
 * Anything DuckDB's parser cannot serialize as SELECT statements is refused.
 * Checked against DuckDB 1.5.5. DuckDB and DuckLake offer no attach option or
 * setting that hides a schema, the metadata catalog, file statistics or
 * inlined rows from a read-only attach, so this check is the control.
 */

import { MAIN_ONLY, type BoundCatalogScope } from "./connection_type";
import { serializeSQL } from "./single_select";

/**
 * The prefixes every relation in DuckDB's `system` catalog (its `main` and
 * `pg_catalog` schemas, which the search path reaches) starts with.
 */
export const SYSTEM_RELATION_PREFIXES: readonly string[] = [
   "duckdb_",
   "pg_",
   "pragma_",
   "sqlite_",
];

/** Table functions that read no catalog or file: they make rows from values. */
export const ALLOWED_TABLE_FUNCTIONS: ReadonlySet<string> = new Set([
   "range",
   "generate_series",
   "unnest",
]);

function hasSystemPrefix(name: string): boolean {
   return SYSTEM_RELATION_PREFIXES.some((prefix) => name.startsWith(prefix));
}

/**
 * Whether `name` (lowercased) can only be a table: not one of DuckDB's own
 * catalog relations ({@link SYSTEM_RELATION_PREFIXES}), and nothing DuckDB
 * would read as a file through a replacement scan (a path, a URL, a glob, or
 * a name with an extension, so no dot at all).
 */
export function isPlainTableName(name: string): boolean {
   return (
      name !== "" && !hasSystemPrefix(name) && !/[./\\:*?[\]{}~]/.test(name)
   );
}

/** Whether scalar function `name` (lowercased) reads the catalog. */
export function isCatalogFunction(name: string): boolean {
   return (
      hasSystemPrefix(name) ||
      name === "current_schemas" ||
      // The session's settings, variables and secrets, which name the
      // catalog's attach and its credentials' scope.
      name === "current_setting" ||
      name === "getvariable" ||
      name === "which_secret" ||
      name.startsWith("has_") ||
      name.endsWith("_description") ||
      name === "format_pg_type" ||
      name === "format_type" ||
      name === "get_block_size"
   );
}

const str = (value: unknown): string =>
   typeof value === "string" ? value.toLowerCase() : "";

/** A function call named with no catalog, and no schema but DuckDB's own `main`. */
function unqualified(fn: Record<string, unknown>): boolean {
   const schema = str(fn.schema);
   return !str(fn.catalog) && (schema === "" || schema === "main");
}

/**
 * The first reference in DuckDB's serialized parse (`json_serialize_sql`) that
 * a managed connection named `alias` may not make, described for the author
 * as they wrote it; undefined when every reference is in one of `schemas`
 * ({@link managedSchemas}).
 */
export function managedCatalogRefusalInParse(
   statements: unknown,
   alias: string,
   schemas: ReadonlySet<string> = MAIN_ONLY,
): string | undefined {
   const catalog = alias.toLowerCase();
   let refused: string | undefined;
   const walk = (node: unknown): void => {
      if (refused || node === null || typeof node !== "object") return;
      if (Array.isArray(node)) {
         node.forEach(walk);
         return;
      }
      const record = node as Record<string, unknown>;
      refused = refusalOfNode(record, catalog, schemas);
      if (refused) return;
      Object.values(record).forEach(walk);
   };
   walk(statements);
   return refused;
}

function refusalOfNode(
   record: Record<string, unknown>,
   catalog: string,
   schemas: ReadonlySet<string>,
): string | undefined {
   switch (record.type) {
      case "SHOW_REF":
         return "a DESCRIBE, SHOW or SUMMARIZE";
      case "DELIM_GET":
      case "BOUND_TABLE_REF":
         return "a table reference it cannot place";
      case "BASE_TABLE": {
         const [c, s, t] = [
            str(record.catalog_name),
            str(record.schema_name),
            str(record.table_name),
         ];
         const shown = `'${[c, s, t].filter(Boolean).join(".")}'`;
         // However it is qualified, a name the catalog lacks falls through
         // the search path (to `system.main`, `system.pg_catalog` or a
         // replacement scan), so the name itself must be one only a table of
         // the catalog can answer to.
         if (!isPlainTableName(t)) return shown;
         if (c) return c === catalog && schemas.has(s) ? undefined : shown;
         if (s) return schemas.has(s) || s === catalog ? undefined : shown;
         return undefined;
      }
      case "TABLE_FUNCTION": {
         const fn = record.function as Record<string, unknown> | undefined;
         const name = str(fn?.function_name);
         if (fn && unqualified(fn) && ALLOWED_TABLE_FUNCTIONS.has(name)) {
            // Its arguments are expressions: walked by the caller.
            return undefined;
         }
         return `the table function '${name || "?"}'`;
      }
   }
   if (
      record.class === "FUNCTION" &&
      typeof record.function_name === "string"
   ) {
      const name = str(record.function_name);
      // DuckDB's parser itself writes some built-ins as `main.<name>`
      // (`list_value` for a list literal): the system catalog's own schema.
      if (!unqualified(record) || isCatalogFunction(name)) {
         return `the function '${name}'`;
      }
   }
   return undefined;
}

/** What a statement on an extract-bound connection reads, lower case. */
export interface BoundReads {
   /** `[schema, table]` in the managed connection's own schemas. */
   moved: [string, string][];
   /** The package's own extract tables. */
   extracts: string[];
}

/** The names a node's own `WITH` declares (its `cte_map`), lower case. */
function cteNamesOf(record: Record<string, unknown>): string[] {
   const map = (record.cte_map as { map?: unknown } | undefined)?.map;
   if (!Array.isArray(map)) return [];
   return map.flatMap((entry) => {
      const key = (entry as { key?: unknown })?.key;
      return typeof key === "string" ? [key.toLowerCase()] : [];
   });
}

/**
 * Scalar functions that disclose the session rather than compute a value:
 * its settings and variables, the catalogs and schemas it sees, who it runs
 * as, the build. On an extract-bound connection the session is a storage
 * destination's, so these would describe the whole catalog's.
 */
export const SESSION_DISCLOSING_FUNCTIONS: ReadonlySet<string> = new Set([
   "current_setting",
   "getvariable",
   "current_database",
   "current_catalog",
   "current_schema",
   "current_schemas",
   "current_user",
   "session_user",
   "user",
   "current_role",
   "version",
   "pragma_version",
]);

/**
 * Why a statement on a package's extract-bound connection may not run (the
 * first reference it may not make, described as written), or what it reads.
 * Stricter than a managed connection's own check: the statement runs on a
 * destination's session, which reads the whole catalog with a credential no
 * scope narrows, so every table must be named in full, in `scope.catalog`,
 * and be either in a schema the managed connection may read or one of this
 * package's own extracts; an unqualified name only as a CTE in scope where
 * it is named (one its own `SELECT` or an enclosing one declares), since
 * DuckDB reads any other unqualified name as a table of the session's own.
 * Functions and table functions are held as on a managed connection, and a
 * function that discloses the session ({@link SESSION_DISCLOSING_FUNCTIONS})
 * is refused.
 */
export function boundCatalogReadsInParse(
   statements: unknown,
   scope: BoundCatalogScope,
): { refused: string } | { reads: BoundReads } {
   const reads: BoundReads = { moved: [], extracts: [] };
   let refused: string | undefined;
   const walk = (node: unknown, ctes: ReadonlySet<string>): void => {
      if (refused || node === null || typeof node !== "object") return;
      if (Array.isArray(node)) {
         for (const child of node) walk(child, ctes);
         return;
      }
      const record = node as Record<string, unknown>;
      const declared = cteNamesOf(record);
      const inScope =
         declared.length > 0 ? new Set([...ctes, ...declared]) : ctes;
      if (record.type === "BASE_TABLE") {
         const [c, s, t] = [
            str(record.catalog_name),
            str(record.schema_name),
            str(record.table_name),
         ];
         const shown = `'${[c, s, t].filter(Boolean).join(".")}'`;
         // Time travel: only an extract generation, at exactly the snapshot
         // its binding names; nothing else is read at another version.
         const at = record.at_clause as
            | { unit?: unknown; expr?: { value?: { value?: unknown } } }
            | null
            | undefined;
         const isExtract =
            c === scope.catalog &&
            s === scope.extractSchema &&
            scope.extracts.has(t);
         const bound = isExtract ? scope.snapshots?.get(t) : undefined;
         const version =
            at && at.unit === "VERSION" ? Number(at.expr?.value?.value) : NaN;
         if (at) {
            if (!isExtract || bound === undefined || version !== bound) {
               refused = `${shown} at another version`;
            }
         } else if (bound !== undefined) {
            refused = `${shown} not at the snapshot its binding names`;
         }
         if (refused) return;
         if (!isPlainTableName(t)) refused = shown;
         else if (!c && !s) {
            if (!inScope.has(t)) refused = shown;
         } else if (c !== scope.catalog) refused = shown;
         else if (scope.schemas.has(s)) reads.moved.push([s, t]);
         else if (s === scope.extractSchema && scope.extracts.has(t)) {
            reads.extracts.push(t);
         } else refused = shown;
      } else if (
         record.class === "FUNCTION" &&
         SESSION_DISCLOSING_FUNCTIONS.has(str(record.function_name))
      ) {
         refused = `the function '${str(record.function_name)}'`;
      } else if (
         // A bare `current_user` parses as a column and binds as the function.
         record.class === "COLUMN_REF" &&
         Array.isArray(record.column_names) &&
         record.column_names.length === 1 &&
         SESSION_DISCLOSING_FUNCTIONS.has(str(record.column_names[0]))
      ) {
         refused = `'${str(record.column_names[0])}'`;
      } else {
         refused = refusalOfNode(record, scope.catalog, scope.schemas);
      }
      if (refused) return;
      for (const child of Object.values(record)) walk(child, inScope);
   };
   walk(statements, new Set());
   return refused !== undefined ? { refused } : { reads };
}

/**
 * {@link boundCatalogReadsInParse} of `sql`; SQL DuckDB's parser does not
 * serialize as SELECT statements is refused.
 */
export async function boundCatalogReads(
   sql: string,
   scope: BoundCatalogScope,
): Promise<{ refused: string } | { reads: BoundReads }> {
   const parsed = await serializeSQL(sql);
   if (parsed.error || !Array.isArray(parsed.statements)) {
      return { refused: "SQL it cannot read as a SELECT" };
   }
   // One SELECT: a second statement is never run beside the one checked.
   if (parsed.statements.length !== 1) {
      return {
         refused: `${parsed.statements.length} statements, where it may run one SELECT`,
      };
   }
   return boundCatalogReadsInParse(parsed.statements, scope);
}

/**
 * Why `sql` may not run on the managed connection `alias`, or undefined when
 * every reference it makes is in one of `schemas`
 * ({@link managedCatalogRefusalInParse}). SQL DuckDB's parser does not
 * serialize as SELECT statements is refused.
 */
export async function managedCatalogRefusal(
   sql: string,
   alias: string,
   schemas: ReadonlySet<string> = MAIN_ONLY,
): Promise<string | undefined> {
   const parsed = await serializeSQL(sql);
   if (parsed.error || !Array.isArray(parsed.statements)) {
      return "SQL it cannot read as a SELECT";
   }
   return managedCatalogRefusalInParse(parsed.statements, alias, schemas);
}

/** {@link managedCatalogRefusal} of a `.table()` path, read as Malloy places it, after FROM. */
export function managedTablePathRefusal(
   tablePath: string,
   alias: string,
   schemas: ReadonlySet<string> = MAIN_ONLY,
): Promise<string | undefined> {
   return managedCatalogRefusal(`SELECT * FROM ${tablePath}`, alias, schemas);
}

/** The author-facing message for a refusal on managed connection `connection`. */
export function managedCatalogMessage(
   what: string,
   connection: string,
   refused: string,
): string {
   return (
      `${what} on managed connection '${connection}' names ${refused}, which ` +
      `it may not: a managed connection reads only its own catalog's tables, ` +
      `in the catalog's main schema or one its readableSchemas lists.`
   );
}

/**
 * DuckDB's suggestion of a near name (`Did you mean "materialized.gated"?`),
 * which it draws from every schema of every attached catalog, so a guessed
 * name would enumerate the tables a managed connection may not name.
 */
const SUGGESTION = /[ \t]*\n?[ \t]*Did you mean [^\n]*/g;

/** `message` without DuckDB's near-name suggestions. */
export function withoutCatalogSuggestions(message: string): string {
   return message.replace(SUGGESTION, "");
}

/**
 * `error` without DuckDB's near-name suggestions in its message and stack, so
 * whatever reports it (a compile diagnostic, a load error, a query's response)
 * names nothing the managed connection may not name. The rest of the message,
 * which names only what the SQL itself wrote, is kept. Edited in place, or,
 * where the error will not take the edit, replaced by a plain error.
 */
export function scrubCatalogSuggestions(error: unknown): unknown {
   if (!(error instanceof Error)) return error;
   const message = withoutCatalogSuggestions(error.message);
   if (message === error.message) return error;
   try {
      error.message = message;
      if (typeof error.stack === "string") {
         error.stack = withoutCatalogSuggestions(error.stack);
      }
      if (error.message === message) return error;
   } catch {
      // Replaced below.
   }
   const replaced = new Error(message);
   replaced.name = error.name;
   return replaced;
}
