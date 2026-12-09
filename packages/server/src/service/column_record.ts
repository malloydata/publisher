// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Malloy type of each column a published version's text reads, recorded
 * when it is published, and the type changes a later load finds against that
 * record (docs/schema-drift.md, section 10, "Collation and type changes").
 *
 * A change of Malloy type that still compiles (a string column that became a
 * number, read only in a `group_by:`) refuses the sources that read the
 * table, as `load-type-changed`; one on a column a gate (`#(access_filter)`,
 * `#(authorize)`) compares refuses the gated source as
 * `load-gate-compare-changed`. A database type change within one Malloy type
 * (an `INT` widened to `BIGINT`) is the same Malloy type, so it is no
 * change. A dropped column is not here: text that reads it stops compiling.
 */
import { buildDerivationBaseMap, malloyPaths } from "./query_text";
import { topLevelStatements } from "./refusal_text";

/**
 * What a publish records of the columns its text reads: by `connection:table`,
 * each column's Malloy type, and (Postgres) each column's collation, `null`
 * for one with none.
 */
export interface ColumnRecord {
   types: Record<string, Record<string, string>>;
   collations?: Record<string, Record<string, string | null>>;
}

interface FieldLike {
   name?: unknown;
   as?: unknown;
   type?: unknown;
   e?: unknown;
   join?: unknown;
   connection?: unknown;
   tablePath?: unknown;
   fields?: unknown;
}

/** Each table a struct reads (its own and its joins'), with its columns' Malloy types. */
function tablesOf(
   struct: FieldLike,
   into: Map<string, Record<string, string>> = new Map(),
): Map<string, Record<string, string>> {
   const fields = Array.isArray(struct.fields)
      ? (struct.fields as FieldLike[])
      : [];
   if (
      struct.type === "table" &&
      typeof struct.connection === "string" &&
      typeof struct.tablePath === "string"
   ) {
      const columns: Record<string, string> = {};
      for (const field of fields) {
         if (
            typeof field.name === "string" &&
            typeof field.type === "string" &&
            field.e === undefined &&
            field.join === undefined
         ) {
            columns[field.name] = field.type;
         }
      }
      into.set(`${struct.connection}:${struct.tablePath}`, columns);
   }
   for (const field of fields) {
      if (field.join !== undefined) tablesOf(field, into);
   }
   return into;
}

/** The sources a model declares or imports, by name. */
function sourcesOf(modelDef: unknown): [string, FieldLike][] {
   const contents = (modelDef as { contents?: Record<string, FieldLike> })
      ?.contents;
   return Object.entries(contents ?? {}).filter(
      ([, def]) => Array.isArray(def?.fields) && def.type !== "query",
   );
}

/** The record of every table the compiled models read. */
export function columnRecordOf(modelDefs: Iterable<unknown>): ColumnRecord {
   const types: ColumnRecord["types"] = {};
   for (const modelDef of modelDefs) {
      for (const [, source] of sourcesOf(modelDef)) {
         for (const [table, columns] of tablesOf(source)) {
            types[table] = { ...types[table], ...columns };
         }
      }
   }
   return { types };
}

/** A source that reads a column whose Malloy type, or (for a gate) collation, changed. */
export interface ColumnChange {
   sourceName: string;
   code: "load-type-changed" | "load-gate-compare-changed";
   column: string;
   connection: string;
   table: string;
}

/** The key of a column in {@link ColumnRecord.collations} and a changed-collation set. */
export function columnKey(table: string, column: string): string {
   return `${table}\u0000${column}`;
}

/**
 * Each source `modelPath` declares that reads a column whose Malloy type
 * changed since `record` was taken, or whose own gate compares a column whose
 * type or collation changed (`collationChanged`, by {@link columnKey}). A
 * column counts as read when the text of the source's statement, or of a
 * source it extends in this file, names it; what reaches it through another
 * definition is refused with that definition, by construction.
 */
export function columnChanges(
   modelPath: string,
   modelDef: unknown,
   text: string | undefined,
   record: ColumnRecord,
   collationChanged: ReadonlySet<string>,
   /** Only the sources `modelPath` declares itself; false takes every source it holds. */
   declaredOnly = true,
): ColumnChange[] {
   const statements = text !== undefined ? topLevelStatements(text) : undefined;
   const bases = text !== undefined ? buildDerivationBaseMap(text) : undefined;
   const statementOf = (name: string) =>
      statements?.find((st) => st.names.includes(name));
   const names = (body: string, column: string) =>
      new RegExp(`(^|[^\\w.])${escapeRegExp(column)}\\b`).test(body);
   /** Whether the text of `name`'s statement, or of a source it extends, names `column`. */
   const reads = (
      name: string,
      column: string,
      seen = new Set<string>(),
   ): boolean => {
      if (text === undefined || !statements) return true;
      if (seen.has(name)) return false;
      seen.add(name);
      const own = statementOf(name);
      if (own && names(text.slice(own.from, own.end), column)) return true;
      return [...(bases?.get(name) ?? [])].some((base) =>
         reads(base, column, seen),
      );
   };
   const changes: ColumnChange[] = [];
   for (const [name, source] of sourcesOf(modelDef)) {
      const declaredAt = (source as { location?: { url?: string } }).location
         ?.url;
      if (
         declaredOnly &&
         declaredAt !== undefined &&
         !decodeURI(declaredAt).endsWith(`/${modelPath}`)
      ) {
         continue;
      }
      const own = statementOf(name);
      const notes =
         text !== undefined && own ? text.slice(own.from, own.head) : "";
      const compared = gateComparedColumns(source, notes);
      const gated = (table: string, column: string) =>
         compared.has(columnKey(table, column));
      let change: ColumnChange | undefined;
      for (const [table, columns] of tablesOf(source)) {
         const recorded = record.types[table] ?? {};
         for (const [column, now] of Object.entries(columns)) {
            const was = recorded[column];
            const typeChanged = was !== undefined && was !== now;
            const collation = collationChanged.has(columnKey(table, column));
            if (!typeChanged && !collation) continue;
            const [connection, ...rest] = table.split(":");
            const at = { column, connection, table: rest.join(":") };
            if ((typeChanged || collation) && gated(table, column)) {
               change = {
                  sourceName: name,
                  code: "load-gate-compare-changed",
                  ...at,
               };
               break;
            }
            if (typeChanged && reads(name, column)) {
               change ??= {
                  sourceName: name,
                  code: "load-type-changed",
                  ...at,
               };
            }
         }
         if (change?.code === "load-gate-compare-changed") break;
      }
      if (change) changes.push(change);
   }
   return changes;
}

/** The gate notes (`#(access_filter)`, `#(authorize)`) among a statement's annotations. */
function gateNotes(notes: string): string[] {
   return notes
      .split("\n")
      .filter((line) => /^\s*#\((access_filter|authorize)\)/.test(line));
}

function escapeRegExp(text: string): string {
   return text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/** A connection as the collation read asks it: its dialect, and a raw read. */
interface CollationConnection {
   dialectName?: string;
   runSQL(sql: string): Promise<{ rows: unknown[] }>;
}

/**
 * The physical columns, by {@link columnKey}, the gates in `notes` compare
 * on `source`: each field a gate expression names, resolved through the
 * compiled IR (a dimension's own expression, a join's struct) down to the
 * table columns it reads.
 */
export function gateComparedColumns(
   source: FieldLike,
   notes: string,
): Set<string> {
   const keys = new Set<string>();
   for (const note of gateNotes(notes)) {
      const expression = note.replace(/^\s*#\((access_filter|authorize)\)/, "");
      for (const path of malloyPaths(expression)) {
         for (const key of columnsReached(source, path, new Set())) {
            keys.add(key);
         }
      }
   }
   return keys;
}

/** The table columns, by {@link columnKey}, `path` reaches from `struct`. */
function columnsReached(
   struct: FieldLike,
   path: readonly string[],
   seen: Set<unknown>,
): string[] {
   const fields = Array.isArray(struct.fields)
      ? (struct.fields as FieldLike[])
      : [];
   // A join is named by its alias (`as`); its `name` is what it reads.
   const field = fields.find((f) => (f.as ?? f.name) === path[0]);
   if (!field || seen.has(field)) return [];
   if (path.length > 1) {
      return field.join !== undefined
         ? columnsReached(field, path.slice(1), seen)
         : [];
   }
   if (field.e !== undefined) {
      seen.add(field);
      return fieldReferences(field.e).flatMap((ref) =>
         columnsReached(struct, ref, seen),
      );
   }
   return struct.type === "table" &&
      typeof struct.connection === "string" &&
      typeof struct.tablePath === "string"
      ? [columnKey(`${struct.connection}:${struct.tablePath}`, path[0])]
      : [];
}

/** Every field path a compiled expression references. */
function fieldReferences(expression: unknown): string[][] {
   const out: string[][] = [];
   const walk = (node: unknown) => {
      if (Array.isArray(node)) {
         node.forEach(walk);
         return;
      }
      if (!node || typeof node !== "object") return;
      const record = node as { node?: unknown; path?: unknown };
      if (record.node === "field" && Array.isArray(record.path)) {
         out.push(record.path as string[]);
      }
      for (const value of Object.values(node)) walk(value);
   };
   walk(expression);
   return out;
}

/**
 * The tables whose columns the gates of a model's sources compare: only
 * their collations are recorded, since only a gate's comparison refuses on
 * a collation change.
 */
export function gatedTables(
   modelDef: unknown,
   text: string | undefined,
): string[] {
   const statements = text !== undefined ? topLevelStatements(text) : undefined;
   if (!statements) return [];
   const tables = new Set<string>();
   for (const [name, source] of sourcesOf(modelDef)) {
      const own = statements.find((st) => st.names.includes(name));
      if (!own) continue;
      for (const key of gateComparedColumns(
         source,
         text!.slice(own.from, own.head),
      )) {
         tables.add(key.split("\u0000")[0]);
      }
   }
   return [...tables];
}

/**
 * Each column's collation, for every Postgres table among `tables`, read
 * from the catalog (`pg_attribute`, which needs no privilege on the table)
 * in one statement per connection: `null` for a column with none. A
 * connection whose read fails, or on another dialect, is left out, and a
 * load then compares only its types.
 */
export async function readCollations(
   tables: readonly string[],
   lookupConnection: (name: string) => Promise<unknown>,
): Promise<NonNullable<ColumnRecord["collations"]>> {
   const collations: NonNullable<ColumnRecord["collations"]> = {};
   const byConnection = new Map<string, string[]>();
   for (const table of new Set(tables)) {
      const [connectionName, ...rest] = table.split(":");
      byConnection.set(connectionName, [
         ...(byConnection.get(connectionName) ?? []),
         rest.join(":"),
      ]);
   }
   for (const [connectionName, names] of byConnection) {
      try {
         const connection = (await lookupConnection(
            connectionName,
         )) as CollationConnection;
         if (connection.dialectName !== "postgres") continue;
         const values = names
            .map((name) => `('${name.replace(/'/g, "''")}')`)
            .join(", ");
         // Malloy's Postgres connection reads each row from a `row` column.
         const { rows } = await connection.runSQL(
            `SELECT json_build_object('table', v.name, 'column', a.attname, 'collation', c.collname) AS row ` +
               `FROM (VALUES ${values}) v(name) ` +
               `JOIN pg_attribute a ON a.attrelid = to_regclass(v.name) AND a.attnum > 0 AND NOT a.attisdropped ` +
               `LEFT JOIN pg_collation c ON c.oid = a.attcollation`,
         );
         for (const row of rows as {
            table?: string;
            column?: string;
            collation?: string;
         }[]) {
            if (
               typeof row?.table !== "string" ||
               typeof row.column !== "string"
            )
               continue;
            const key = `${connectionName}:${row.table}`;
            collations[key] = {
               ...collations[key],
               [row.column]: row.collation ?? null,
            };
         }
      } catch {
         // Unread: this connection's collations are not compared.
      }
   }
   return collations;
}

/** The columns ({@link columnKey}) whose collation differs from `record`'s, now. */
export async function changedCollations(
   record: ColumnRecord,
   lookupConnection: (name: string) => Promise<unknown>,
): Promise<string[]> {
   if (!record.collations) return [];
   const now = await readCollations(
      Object.keys(record.collations),
      lookupConnection,
   );
   const changed: string[] = [];
   for (const [table, columns] of Object.entries(record.collations)) {
      const current = now[table];
      if (!current) continue;
      for (const [column, was] of Object.entries(columns)) {
         if (column in current && current[column] !== was) {
            changed.push(columnKey(table, column));
         }
      }
   }
   return changed;
}
