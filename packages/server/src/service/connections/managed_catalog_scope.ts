// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What SQL on a `managed` DuckLake connection may name: the catalog's own
 * `main` schema and the schemas its config lists in `readableSchemas`
 * ({@link managedSchemas}), and nothing else.
 *
 * A managed connection's storage secret and file allowlist reach only those
 * schemas' files (connections/types/ducklake_catalog.ts, `storageSecretScope`), but DuckLake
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
import { mayNameSavedTarget, SAVED_TARGETS } from "../core/saved_target";
import { judgeSQL } from "../duckdb/single_select";
import { quoteIdentifier } from "../core/quoting";
import type { SqlReference } from "../model/author_sql_facts";

type TableReference = Exclude<SqlReference, { neverManaged: string }>;

/** What a refusal says of text DuckDB's parser does not read as SELECT statements. */
const NO_SELECT = "SQL it cannot read as a SELECT";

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
const ALLOWED_TABLE_FUNCTIONS: ReadonlySet<string> = new Set([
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
function isCatalogFunction(name: string): boolean {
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
 * What one node of DuckDB's serialized parse names, before any scope is
 * asked: a table as written, or what no managed connection may name;
 * undefined for a node that names neither.
 */
function referenceOfNode(
   record: Record<string, unknown>,
): SqlReference | undefined {
   switch (record.type) {
      case "SHOW_REF":
         return { neverManaged: "a DESCRIBE, SHOW or SUMMARIZE" };
      case "DELIM_GET":
      case "BOUND_TABLE_REF":
         return { neverManaged: "a table reference it cannot place" };
      case "BASE_TABLE":
         return {
            catalog: str(record.catalog_name),
            schema: str(record.schema_name),
            table: str(record.table_name),
            ...(record.at_clause ? { atVersion: true as const } : {}),
         };
      case "TABLE_FUNCTION": {
         const fn = record.function as Record<string, unknown> | undefined;
         const name = str(fn?.function_name);
         if (fn && unqualified(fn) && ALLOWED_TABLE_FUNCTIONS.has(name)) {
            // Its arguments are expressions: walked by the caller.
            return undefined;
         }
         return { neverManaged: `the table function '${name || "?"}'` };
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
         return { neverManaged: `the function '${name}'` };
      }
   }
   return undefined;
}

/** What DuckDB's serialized parse (`json_serialize_sql`) names, in the order met: all that a verdict on a managed connection's schemas needs of it. */
export function sqlReferencesInParse(statements: unknown): SqlReference[] {
   const found: SqlReference[] = [];
   const walk = (node: unknown): void => {
      if (node === null || typeof node !== "object") return;
      if (Array.isArray(node)) {
         node.forEach(walk);
         return;
      }
      const reference = referenceOfNode(node as Record<string, unknown>);
      if (reference) found.push(reference);
      Object.values(node).forEach(walk);
   };
   walk(statements);
   return found;
}

/** {@link sqlReferencesInParse} of `sql`; null when DuckDB's parser does not serialize it as SELECT statements. */
async function sqlReferences(sql: string): Promise<SqlReference[] | null> {
   const parsed = await judgeSQL(sql);
   if (parsed.error || !Array.isArray(parsed.statements)) return null;
   return sqlReferencesInParse(parsed.statements);
}

/** A table reference as its author wrote it, lower case. */
function shownTable({ catalog, schema, table }: TableReference): string {
   return `'${[catalog, schema, table].filter(Boolean).join(".")}'`;
}

/**
 * Why `reference` may not be made on a managed connection named `catalog`
 * (lower case), described as its author wrote it; undefined when it is in one
 * of `schemas` ({@link managedSchemas}).
 */
function managedReferenceRefusal(
   reference: SqlReference,
   catalog: string,
   schemas: ReadonlySet<string>,
): string | undefined {
   if ("neverManaged" in reference) return reference.neverManaged;
   const { catalog: c, schema: s, table: t } = reference;
   const shown = shownTable(reference);
   // However it is qualified, a name the catalog lacks falls through
   // the search path (to `system.main`, `system.pg_catalog` or a
   // replacement scan), so the name itself must be one only a table of
   // the catalog can answer to.
   if (!isPlainTableName(t)) return shown;
   if (c) return c === catalog && schemas.has(s) ? undefined : shown;
   if (s) return schemas.has(s) || s === catalog ? undefined : shown;
   return undefined;
}

/** The first of `references` a managed connection named `alias` may not make ({@link managedReferenceRefusal}). */
function managedRefusalOf(
   references: readonly SqlReference[],
   alias: string,
   schemas: ReadonlySet<string>,
): string | undefined {
   const catalog = alias.toLowerCase();
   for (const reference of references) {
      const refused = managedReferenceRefusal(reference, catalog, schemas);
      if (refused) return refused;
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

/** The refusal code of a model-text read past what its package binds. */
const EXTRACT_READ_OUT_OF_SCOPE = "extract-read-out-of-scope";

/**
 * The author-facing refusal of a read by model text (a `.table()` path, a
 * `.sql()` source, a `sql_*` expression) of `refused`, a table of a storage
 * destination's schema, or any table at a version, that its package does
 * not bind.
 */
export function extractReadOutOfScopeMessage(
   what: string,
   connection: string,
   refused: string,
): string {
   return (
      `${EXTRACT_READ_OUT_OF_SCOPE}: ${what} on '${connection}' reads ` +
      `${refused}, which it may not. Model text reads a table Publisher ` +
      `wrote in a storage destination's schema only as the package's own ` +
      `extract readers do: through its extracts' targets, at the bound ` +
      `snapshot. It reads no other package's extract, no stored table, and ` +
      `no table at a version (AT (VERSION ...)) its package does not bind. ` +
      `Read another package's data through that package's sources, over its API.`
   );
}

/** What a node's own `WITH` declares (its `cte_map`), in order: each name, lower case, and its body. */
function ctesOf(
   record: Record<string, unknown>,
): { name: string; body: unknown }[] {
   const map = (record.cte_map as { map?: unknown } | undefined)?.map;
   if (!Array.isArray(map)) return [];
   return map.flatMap((entry) => {
      const { key, value } = (entry ?? {}) as {
         key?: unknown;
         value?: unknown;
      };
      return typeof key === "string"
         ? [{ name: key.toLowerCase(), body: value }]
         : [];
   });
}

/**
 * Walk `node`, a serialized parse, calling `visit` on each object with the
 * CTE names in scope there, as DuckDB binds them: a CTE's body sees the CTEs
 * its `WITH` declares before it, never a later one, which DuckDB reads as a
 * table; a recursive CTE sees its own name only in its recursive (right)
 * branch, its anchor reading that name as a table too; the rest of the node
 * sees them all, and a nested `WITH` adds its own. Stops when `visit`
 * returns true.
 */
function walkScoped(
   node: unknown,
   visit: (
      record: Record<string, unknown>,
      ctes: ReadonlySet<string>,
   ) => boolean,
): void {
   const walk = (at: unknown, ctes: ReadonlySet<string>): boolean => {
      if (at === null || typeof at !== "object") return false;
      if (Array.isArray(at)) return at.some((child) => walk(child, ctes));
      const record = at as Record<string, unknown>;
      let before = ctes;
      for (const { name, body } of ctesOf(record)) {
         if (walk(body, before)) return true;
         before = new Set([...before, name]);
      }
      if (visit(record, before)) return true;
      const recursive =
         record.type === "RECURSIVE_CTE_NODE" ? str(record.cte_name) : "";
      return Object.entries(record).some(([key, child]) => {
         if (key === "cte_map") return false;
         if (recursive && key === "right") {
            return walk(child, new Set([...before, recursive]));
         }
         return walk(child, before);
      });
   };
   walk(node, new Set());
}

/**
 * Scalar functions that disclose the session rather than compute a value:
 * its settings and variables, the catalogs and schemas it sees, who it runs
 * as, the build. On an extract-bound connection the session is a storage
 * destination's, so these would describe the whole catalog's.
 */
const SESSION_DISCLOSING_FUNCTIONS: ReadonlySet<string> = new Set([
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
 * first reference it may not make, described as written, and whether it is
 * a read past what the package binds, {@link
 * EXTRACT_READ_OUT_OF_SCOPE}), or what it reads.
 * Held to what the managed connection reads, plus the destination's extract
 * schema: the statement runs on a destination's session, which reads the
 * whole catalog with a credential no scope narrows, so every table must be
 * named in full, in `scope.catalog`, and be in a schema the managed
 * connection may read or in the extract schema, where Publisher writes its
 * extracts (this package's own, read at the snapshot its binding names, and
 * no other: never another package's extract, a stored table, nor any table
 * at another version); an unqualified name only as a CTE in scope where it
 * is named (one its own `SELECT` or an enclosing one declares), since
 * DuckDB reads any other unqualified name as a table of the session's own.
 * Functions and table functions are held as on a managed connection, and a
 * function that discloses the session ({@link SESSION_DISCLOSING_FUNCTIONS})
 * is refused.
 */
export function boundCatalogReadsInParse(
   statements: unknown,
   scope: BoundCatalogScope,
): { refused: string; outOfScope?: true } | { reads: BoundReads } {
   const reads: BoundReads = { moved: [], extracts: [] };
   let refused: string | undefined;
   let outOfScope = false;
   walkScoped(statements, (record, inScope) => {
      if (record.type === "BASE_TABLE") {
         const [c, s, t] = [
            str(record.catalog_name),
            str(record.schema_name),
            str(record.table_name),
         ];
         const shown = `'${[c, s, t].filter(Boolean).join(".")}'`;
         // A generation this package's readers compile to is read at
         // exactly the snapshot its binding names (as the rename writes it),
         // or with none bound, at no version; any other read of a table of
         // the extract schema (another package's extract, a stored table, a
         // generation at another version) is refused. A table of the managed connection's
         // is read at no version, since the destination's credential reaches
         // files its scope does not. DuckDB 2.0 serializes a constant as
         // `literal: { kind, text }`.
         const at = record.at_clause as
            | {
                 unit?: unknown;
                 expr?: { literal?: { kind?: unknown; text?: unknown } };
              }
            | null
            | undefined;
         const inExtractSchema =
            c === scope.catalog && s === scope.extractSchema;
         const bound = scope.snapshots?.get(t);
         const literal = at?.expr?.literal;
         const version =
            at?.unit === "VERSION" &&
            literal?.kind === "INTEGER" &&
            typeof literal.text === "string"
               ? Number(literal.text)
               : NaN;
         const isExtract =
            inExtractSchema &&
            scope.extracts.has(t) &&
            (bound === undefined ? !at : version === bound);
         if (at && !inExtractSchema) {
            refused = `${shown} at another version`;
            outOfScope = true;
         } else if (!isPlainTableName(t)) refused = shown;
         else if (!c && !s) {
            if (!inScope.has(t)) refused = shown;
         } else if (c !== scope.catalog) refused = shown;
         else if (isExtract) reads.extracts.push(t);
         else if (inExtractSchema) {
            refused = at ? `${shown} at another version` : shown;
            outOfScope = true;
         } else if (scope.schemas.has(s)) reads.moved.push([s, t]);
         else refused = shown;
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
         const reference = referenceOfNode(record);
         refused =
            reference &&
            managedReferenceRefusal(reference, scope.catalog, scope.schemas);
      }
      return refused !== undefined;
   });
   return refused === undefined
      ? { reads }
      : outOfScope
        ? { refused, outOfScope: true }
        : { refused };
}

/** {@link textOutOfScope} of `sql`; SQL that does not parse is left to the scope check, which refuses it. */
export async function modelTextOutOfScope(
   sql: string,
   alias: string,
   publisherSchemas: ReadonlySet<string>,
): Promise<string | undefined> {
   return textOutOfScope(
      (await sqlReferences(sql)) ?? [],
      alias,
      publisherSchemas,
   );
}

/** What model text on a managed connection may name, by its settings. */
export interface ManagedTextScope {
   /** The schemas it reads ({@link managedSchemas}). */
   schemas: ReadonlySet<string>;
   /** The schemas storage destinations over its catalog write into (`publisherSchemasOf`). */
   publisherSchemas: ReadonlySet<string>;
   /**
    * Set where the connection is bound to its package's extracts: the
    * destination that holds them, lower case. Only the schemas are judged
    * then. Every other rule of a text, and which extracts it may read, no
    * setting changes, and {@link boundCatalogReads} holds each statement to.
    */
   extracts?: {
      catalog: string;
      schema: string;
      /** The targets that the package declares on the connection. */
      targets: ReadonlySet<string>;
   };
}

const TABLE_SOURCE = "A .table() source";

/** Whether `sql` is a `.table()` source that a save wrote for one of `targets`. */
function readsSavedTarget(
   what: string,
   sql: SqlReference[],
   targets: ReadonlySet<string>,
): boolean {
   const [read, ...more] = sql;
   return (
      what === TABLE_SOURCE &&
      read !== undefined &&
      more.length === 0 &&
      !("neverManaged" in read) &&
      read.catalog === "" &&
      read.schema === SAVED_TARGETS &&
      read.atVersion === undefined &&
      targets.has(read.table)
   );
}

/** The first of `references` that uses the name only a save may give a target. */
const namesSavedTarget = (
   references: readonly SqlReference[],
): TableReference | undefined =>
   references.find(
      (r): r is TableReference =>
         !("neverManaged" in r) &&
         (r.catalog === SAVED_TARGETS || r.schema === SAVED_TARGETS),
   );

/**
 * Why text on a connection bound to its package's extracts may not load for how it
 * names an extract's target; undefined when it may. The connection puts an address
 * in place of the name that a save gives a target, before it checks a statement. So
 * an author may not write that name: the load would not see what they read.
 */
export async function savedTargetRefusal(
   connection: string,
   what: string,
   sql: string,
   targets: ReadonlySet<string> = new Set(),
): Promise<{ refused?: string; isTarget?: true }> {
   if (!mayNameSavedTarget(sql)) return {};
   const references = await sqlReferences(sql);
   if (references === null) {
      return { refused: managedCatalogMessage(what, connection, NO_SELECT) };
   }
   if (readsSavedTarget(what, references, targets)) return { isTarget: true };
   const named = namesSavedTarget(references);
   return named
      ? { refused: managedCatalogMessage(what, connection, shownTable(named)) }
      : {};
}

/**
 * Why text on a connection bound to its package's extracts may not run: the
 * first table it names in a schema that the settings do not let it read.
 */
function boundTextOutOfSchemas(
   references: readonly SqlReference[],
   alias: string,
   { schemas, publisherSchemas }: ManagedTextScope,
   { catalog, schema }: { catalog: string; schema: string },
): string | undefined {
   const named = namesSavedTarget(references);
   if (named) return shownTable(named);
   for (const reference of references) {
      if ("neverManaged" in reference) continue;
      const { catalog: c, schema: s } = reference;
      // With no schema it is a CTE, or refused at the load.
      if (!s || (c && c !== catalog && c !== alias.toLowerCase())) continue;
      if (s === schema) continue;
      if (!schemas.has(s) || publisherSchemas.has(s)) {
         return shownTable(reference);
      }
   }
   return undefined;
}

/**
 * The first of `references` that model text on the managed connection
 * `alias` makes past its own schemas: a table of one of `publisherSchemas`,
 * which only an extract-bound connection's checked statements read, or any
 * table at a version (`AT (...)`), since model text binds no version of a
 * managed connection's tables. Raw SQL routes are not held to this.
 */
function textOutOfScope(
   references: readonly SqlReference[],
   alias: string,
   publisherSchemas: ReadonlySet<string>,
): string | undefined {
   const catalog = alias.toLowerCase();
   for (const reference of references) {
      if ("neverManaged" in reference) continue;
      const { catalog: c, schema: s, atVersion } = reference;
      if (atVersion) return `${shownTable(reference)} at another version`;
      if (s && publisherSchemas.has(s) && (!c || c === catalog)) {
         return shownTable(reference);
      }
   }
   return undefined;
}

/**
 * Why model text on a managed connection may not run under `scope`, as its
 * author reads it; undefined when it may. The one rule for
 * it: the load asks it of the text it parsed ({@link managedTextFact}), and a
 * query of what was kept of that text.
 */
export function managedTextRefusal(
   { connection, what, reads }: ManagedText,
   scope: ManagedTextScope,
): string | undefined {
   const { schemas, publisherSchemas, extracts } = scope;
   if (reads === null)
      return managedCatalogMessage(what, connection, NO_SELECT);
   if (extracts) {
      if (readsSavedTarget(what, reads, extracts.targets)) return undefined;
      const past = boundTextOutOfSchemas(reads, connection, scope, extracts);
      return past && managedCatalogMessage(what, connection, past);
   }
   const outOfScope = textOutOfScope(reads, connection, publisherSchemas);
   if (outOfScope) {
      return extractReadOutOfScopeMessage(what, connection, outOfScope);
   }
   const refused = managedRefusalOf(reads, connection, schemas);
   return refused && managedCatalogMessage(what, connection, refused);
}

/** One SQL text on a managed connection, and what it names (null: no SELECT statements). */
interface ManagedText {
   connection: string;
   /** What the author wrote it as (`AuthorSqlFact.what`), opening its refusal. */
   what: string;
   reads: SqlReference[] | null;
}

/** What {@link managedTextRefusal} judges of `sql`, parsed now. */
export async function managedTextFact(
   connection: string,
   what: string,
   sql: string,
): Promise<ManagedText> {
   return { connection, what, reads: await sqlReferences(sql) };
}

/**
 * {@link boundCatalogReadsInParse} of `sql`; SQL DuckDB's parser does not
 * serialize as SELECT statements is refused.
 */
export async function boundCatalogReads(
   sql: string,
   scope: BoundCatalogScope,
): Promise<{ refused: string; outOfScope?: true } | { reads: BoundReads }> {
   const parsed = await judgeSQL(sql);
   if (parsed.error || !Array.isArray(parsed.statements)) {
      return { refused: NO_SELECT };
   }
   // One SELECT: a second statement is never run beside the one checked.
   if (parsed.statements.length !== 1) {
      return {
         refused: `${parsed.statements.length} statements, where it may run one SELECT`,
      };
   }
   return boundCatalogReadsInParse(parsed.statements, scope);
}

/** Where one table reference moves, that it stays as written, or why it may not. */
export type TableMove = { to: string } | { keep: true } | { refused: string };

/** For {@link renameCatalog}: every catalog that a table is named in. */
export const ANY_CATALOG = Symbol("any catalog");

/**
 * `sql` with each table it names in full in catalog `from` named in catalog
 * `to` instead, any other reference as written: one catalog, attached under two
 * names. Refused as {@link moveTableReferences} refuses.
 */
export async function renameCatalog(
   sql: string,
   from: string | typeof ANY_CATALOG | undefined,
   to: string,
): Promise<{ sql: string } | { refused: string }> {
   const own = to.toLowerCase();
   const catalog = from === ANY_CATALOG ? from : from?.toLowerCase();
   if (!catalog || catalog === own) return { sql };
   return moveTableReferences(sql, (parts) =>
      parts.length === 3 &&
      parts[0] !== own &&
      (catalog === ANY_CATALOG || parts[0] === catalog)
         ? {
              to: [to, parts[1], parts[2]]
                 .map((p) => quoteIdentifier(p, "duckdb"))
                 .join("."),
           }
         : { keep: true },
   );
}

/**
 * `sql`, one SELECT, with each table it names rewritten where `place` puts
 * it, or the first reference `place` refuses. `place` takes a reference's
 * parts as written, lower case (`[t]`, `[s, t]` or `[c, s, t]`). A name a
 * `WITH` in scope declares is left as written, and so is every character
 * outside a table's path. SQL DuckDB's parser does not serialize as one
 * SELECT, or a reference it cannot place in the text, is refused.
 */
export async function moveTableReferences(
   sql: string,
   place: (parts: string[]) => TableMove,
): Promise<{ sql: string } | { refused: string }> {
   const parsed = await judgeSQL(sql);
   if (parsed.error || !Array.isArray(parsed.statements)) {
      return { refused: NO_SELECT };
   }
   if (parsed.statements.length !== 1) {
      return {
         refused: `${parsed.statements.length} statements, where it may run one SELECT`,
      };
   }
   // DuckDB places a reference by its byte in the UTF-8 text.
   const bytes = Buffer.from(sql, "utf8");
   const charOffset = (byte: number) =>
      Number.isInteger(byte) && byte >= 0 && byte < bytes.length
         ? bytes.subarray(0, byte).toString("utf8").length
         : -1;
   const edits = new Map<number, { end: number; to: string }>();
   let refused: string | undefined;
   walkScoped(parsed.statements, (record, inScope) => {
      if (record.type !== "BASE_TABLE") return false;
      const parts = [
         str(record.catalog_name),
         str(record.schema_name),
         str(record.table_name),
      ].filter(Boolean);
      if (parts.length === 1 && inScope.has(parts[0])) return false;
      const start = charOffset(Number(record.query_location));
      const end = pathEnd(sql, start, parts);
      const move = place(parts);
      if (end === undefined) refused = `'${parts.join(".")}'`;
      else if ("refused" in move) refused = move.refused;
      else if ("to" in move) edits.set(start, { end, to: move.to });
      return refused !== undefined;
   });
   if (refused !== undefined) return { refused };
   let out = sql;
   for (const [start, { end, to }] of [...edits].sort((a, b) => b[0] - a[0])) {
      out = out.slice(0, start) + to + out.slice(end);
   }
   return { sql: out };
}

/**
 * Where the table path that starts at `start` in `sql` ends, when it is
 * written there as `parts` (each bare or double-quoted, dot-separated,
 * matched case-insensitively); undefined when it is not.
 */
function pathEnd(
   sql: string,
   start: number,
   parts: readonly string[],
): number | undefined {
   if (!Number.isInteger(start) || start < 0 || start >= sql.length) {
      return undefined;
   }
   let i = start;
   for (let k = 0; k < parts.length; k++) {
      if (k > 0) {
         while (/\s/.test(sql[i] ?? "")) i++;
         if (sql[i] !== ".") return undefined;
         i++;
         while (/\s/.test(sql[i] ?? "")) i++;
      }
      let name: string;
      if (sql[i] === '"') {
         let j = i + 1;
         name = "";
         for (;;) {
            if (j >= sql.length) return undefined;
            if (sql[j] === '"') {
               if (sql[j + 1] !== '"') break;
               j++;
            }
            name += sql[j];
            j++;
         }
         i = j + 1;
      } else {
         const bare = /^[A-Za-z_][A-Za-z0-9_$]*/.exec(sql.slice(i));
         if (!bare) return undefined;
         name = bare[0];
         i += name.length;
      }
      if (name.toLowerCase() !== parts[k]) return undefined;
   }
   return i;
}

/**
 * Why `sql` may not run on the managed connection `alias`, or undefined when
 * every reference it makes is in one of `schemas`
 * ({@link managedReferenceRefusal}). SQL DuckDB's parser does not
 * serialize as SELECT statements is refused.
 */
export async function managedCatalogRefusal(
   sql: string,
   alias: string,
   schemas: ReadonlySet<string> = MAIN_ONLY,
): Promise<string | undefined> {
   const references = await sqlReferences(sql);
   return references === null
      ? NO_SELECT
      : managedRefusalOf(references, alias, schemas);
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
const SUGGESTION = "Did you mean ";

/** `message` without DuckDB's near-name suggestions. */
export function withoutCatalogSuggestions(message: string): string {
   let kept = "";
   let from = 0; // what `message` holds before this is in `kept`, or dropped
   for (;;) {
      const at = message.indexOf(SUGGESTION, from);
      if (at < 0) return kept + message.slice(from);
      // With the blanks before it, across one line break.
      let start = blanksBefore(message, at, from);
      if (start > from && message[start - 1] === "\n") {
         start = blanksBefore(message, start - 1, from);
      }
      kept += message.slice(from, start);
      const lineEnd = message.indexOf("\n", at);
      from = lineEnd < 0 ? message.length : lineEnd;
   }
}

/** Where the spaces and tabs that end at `end` start, no earlier than `from`. */
function blanksBefore(text: string, end: number, from: number): number {
   let start = end;
   while (
      start > from &&
      (text[start - 1] === " " || text[start - 1] === "\t")
   ) {
      start--;
   }
   return start;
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
