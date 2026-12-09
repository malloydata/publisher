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
import { isOnRoute, payloadOfNote } from "./annotation_reader";
import { ACCESS_FILTER_ROUTE, AUTHORIZE_ROUTE } from "./authorize_routes";
import { annotationNotesIn, lexAll } from "./malloy_lexer_core";
import { boundedRows } from "./bounded_sql";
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
   /**
    * The tables (`connection:table`) whose entries no accepting publish took:
    * a load of this version read them, because the record it was given held
    * none for them (`baseline-from-first-load`, one finding per table). The
    * server's own mark; a placement request never sends it.
    */
   firstLoad?: string[];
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
   const key = relationKey(struct);
   if (struct.type === "query_source") {
      // A source derived from a query reads what the query's base reads.
      const base = (struct as { query?: { structRef?: unknown } }).query
         ?.structRef;
      if (base && typeof base === "object") tablesOf(base as FieldLike, into);
   }
   if (key !== undefined) {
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
      into.set(key, { ...into.get(key), ...columns });
   }
   for (const field of fields) {
      if (field.join !== undefined) tablesOf(field, into);
   }
   return into;
}

/**
 * What a struct reads directly, as a record key: `connection:table` for a
 * table, `connection:sql:<select>` for a `.sql()` source; undefined for
 * anything else (a query, whose base is read instead).
 */
function relationKey(struct: FieldLike): string | undefined {
   if (typeof struct.connection !== "string") return undefined;
   if (struct.type === "table" && typeof struct.tablePath === "string") {
      return `${struct.connection}:${struct.tablePath}`;
   }
   const select = (struct as { selectStr?: unknown }).selectStr;
   if (struct.type === "sql_select" && typeof select === "string") {
      return `${struct.connection}:${SQL_PREFIX}${select}`;
   }
   return undefined;
}

/** The table part of a {@link relationKey} for a `.sql()` source. */
const SQL_PREFIX = "sql:";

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
      const compared = gateComparedColumns(
         source,
         notes,
         text !== undefined && own ? text.slice(own.head, own.end) : "",
      );
      const gated = (table: string, column: string) =>
         compared.has(columnKey(table, column));
      let change: ColumnChange | undefined;
      for (const [table, columns] of tablesOf(source)) {
         const recorded = record.types[table];
         if (recorded === undefined) continue;
         for (const [column, now] of Object.entries(columns)) {
            // A column the record holds no type for, on a table it records,
            // is a change: fail closed rather than pass what was never seen.
            const was = recorded[column];
            const typeChanged = was !== now;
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

/**
 * The payloads of the gate notes (`#(access_filter)`, `#(authorize)`) a
 * source carries, as the compiler attached them: its statement's notes and
 * its own definition's (`source:\n  #(authorize) …\n  s is …`), in any
 * spelling the registry routes there (a bracket, a block). Read from the
 * compiled source's annotation; `notes` (the statement's notes as text) only
 * when it carries none.
 */
function gatePayloads(source: FieldLike, notes: string): string[] {
   const annotation = (
      source as {
         annotation?: {
            notes?: { text?: unknown }[];
            blockNotes?: { text?: unknown }[];
         };
      }
   ).annotation;
   const compiled = [
      ...(annotation?.blockNotes ?? []),
      ...(annotation?.notes ?? []),
   ].flatMap((note) => (typeof note.text === "string" ? [note.text] : []));
   const texts =
      compiled.length > 0
         ? compiled
         : annotationNotesIn(notes, lexAll(notes) ?? [], 0, notes.length).map(
              (n) => n.text,
           );
   return texts
      .filter(
         (text) =>
            isOnRoute(text, AUTHORIZE_ROUTE) ||
            isOnRoute(text, ACCESS_FILTER_ROUTE),
      )
      .map((text) => payloadOfNote(text));
}

function escapeRegExp(text: string): string {
   return text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/** A connection as the collation read asks it: its dialect, and a raw read. */
type CollationConnection = Parameters<typeof boundedRows>[0] & {
   dialectName?: string;
};

/**
 * The physical columns, by {@link columnKey}, the gates of `source` compare.
 * Each field a gate expression (`notes`) names is resolved through the
 * compiled IR (a dimension's own expression, a rename to its column, a join
 * by its alias) to the table columns it reads. When that resolution is not
 * complete and certain (a field it cannot follow, a source over `.sql()` or
 * a query, a `where:` in `body` that reads a given beside the gate), every
 * column the source reads, through its whole chain, counts as compared:
 * precise resolution only ever narrows what a change refuses.
 */
export function gateComparedColumns(
   source: FieldLike,
   notes: string,
   body: string,
): Set<string> {
   const expressions = gatePayloads(source, notes);
   if (expressions.length === 0) return new Set();
   const keys = new Set<string>();
   let complete =
      source.type === "table" &&
      // A `where:` reading a given scopes rows as a gate does.
      !/\$[A-Za-z_]/.test(stripNotes(body));
   for (const expression of expressions) {
      for (const path of malloyPaths(expression)) {
         const reached = columnsReached(source, path, new Set());
         if (reached === undefined) complete = false;
         else for (const key of reached) keys.add(key);
      }
   }
   if (complete) return keys;
   const all = new Set<string>();
   for (const [table, columns] of tablesOf(source)) {
      for (const column of Object.keys(columns)) {
         all.add(columnKey(table, column));
      }
   }
   return all;
}

/** `text` without its `#` annotation lines. */
function stripNotes(text: string): string {
   return text
      .split("\n")
      .filter((line) => !/^\s*#/.test(line))
      .join("\n");
}

/** Malloy's words a gate expression names that are no field. */
const GATE_WORDS = new Set([
   "and",
   "or",
   "not",
   "in",
   "is",
   "null",
   "true",
   "false",
   "like",
   "ilike",
]);

/**
 * The table columns, by {@link columnKey}, `path` reaches from `struct`, or
 * undefined when it cannot be followed with certainty to a table column.
 * A Malloy word (`in`, `and`) reaches nothing.
 */
function columnsReached(
   struct: FieldLike,
   path: readonly string[],
   seen: Set<unknown>,
): string[] | undefined {
   if (path.length === 1 && GATE_WORDS.has(path[0].toLowerCase())) return [];
   const fields = Array.isArray(struct.fields)
      ? (struct.fields as FieldLike[])
      : [];
   // A join or a renamed column is named by its alias (`as`); its `name`
   // is what it reads.
   const field = fields.find((f) => (f.as ?? f.name) === path[0]);
   if (!field || seen.has(field)) return undefined;
   if (path.length > 1) {
      return field.join !== undefined && field.type === "table"
         ? columnsReached(field, path.slice(1), seen)
         : undefined;
   }
   if (field.e !== undefined) {
      seen.add(field);
      const keys: string[] = [];
      for (const ref of fieldReferences(field.e)) {
         const reached = columnsReached(struct, ref, seen);
         if (reached === undefined) return undefined;
         keys.push(...reached);
      }
      return keys;
   }
   const key = relationKey(struct);
   return struct.type === "table" &&
      key !== undefined &&
      typeof field.name === "string"
      ? [columnKey(key, field.name)]
      : undefined;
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
         text!.slice(own.head, own.end),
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
   types: ColumnRecord["types"],
   lookupConnection: (name: string) => Promise<unknown>,
): Promise<NonNullable<ColumnRecord["collations"]>> {
   const collations: NonNullable<ColumnRecord["collations"]> = {};
   const byConnection = new Map<string, string[]>();
   const selects: { key: string; connectionName: string; select: string }[] =
      [];
   for (const table of new Set(tables)) {
      const [connectionName, ...rest] = table.split(":");
      const name = rest.join(":");
      if (name.startsWith(SQL_PREFIX)) {
         selects.push({
            key: table,
            connectionName,
            select: name.slice(SQL_PREFIX.length),
         });
         continue;
      }
      byConnection.set(connectionName, [
         ...(byConnection.get(connectionName) ?? []),
         name,
      ]);
   }
   for (const { key, connectionName, select } of selects) {
      // Only text has a collation (`COLLATION FOR` refuses any other type).
      const columns = Object.entries(types[key] ?? {})
         .filter(([, type]) => type === "string")
         .map(([column]) => column);
      if (columns.length === 0) continue;
      try {
         const connection = (await lookupConnection(
            connectionName,
         )) as CollationConnection;
         if (connection.dialectName !== "postgres") continue;
         // `COLLATION FOR` reads a column's collation from its type, so a
         // row of NULLs (the outer join, over no rows) still answers it.
         const pairs = columns
            .map(
               (column) =>
                  `'${column.replace(/'/g, "''")}', collation for (q."${column.replace(/"/g, '""')}")`,
            )
            .join(", ");
         const rows = await boundedRows(
            connection,
            `SELECT json_build_object(${pairs}) AS row ` +
               `FROM (SELECT 1) one LEFT JOIN (${select}) q ON false`,
         );
         const row = (rows as Record<string, unknown>[])[0] ?? {};
         collations[key] = Object.fromEntries(
            columns.map((column) => [
               column,
               typeof row[column] === "string" ? (row[column] as string) : null,
            ]),
         );
      } catch {
         // Unread: this source's collations are not compared.
      }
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
         const rows = await boundedRows(
            connection,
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

/**
 * The columns ({@link columnKey}) whose collation `now` (read for the tables
 * the compiled model's gates compare, never for a record's keys) differs
 * from `compared`'s. A column of a table `compared` records collations for,
 * with no collation recorded, counts as changed. A table it records none
 * for is not compared here: {@link completeBaseline} takes it from the load
 * and reports it.
 */
export function collationDrift(
   compared: ColumnRecord | undefined,
   now: ColumnRecord["collations"],
): string[] {
   const changed: string[] = [];
   for (const [table, columns] of Object.entries(now ?? {})) {
      const was = compared?.collations?.[table];
      if (!was) continue;
      for (const [column, collation] of Object.entries(columns)) {
         if (!(column in was) || was[column] !== collation) {
            changed.push(columnKey(table, column));
         }
      }
   }
   return changed;
}

/** Every table a record names, in its types or its collations. */
function recordTables(record: ColumnRecord | undefined): Set<string> {
   return new Set([
      ...Object.keys(record?.types ?? {}),
      ...Object.keys(record?.collations ?? {}),
   ]);
}

/**
 * The record a load compares against, before it reads anything: per table,
 * the stored entry an accepting publish took, else the entry a placement
 * sent, else a stored entry an earlier load read (still `firstLoad`). A
 * placement fills a table the stored record holds only from a load; it never
 * overrides one an accepting publish took. Undefined when neither holds a
 * table: an empty record is no record.
 */
export function combineRecords(
   stored: ColumnRecord | undefined,
   placed: ColumnRecord | undefined,
): ColumnRecord | undefined {
   const storedFirst = new Set(stored?.firstLoad ?? []);
   const types: ColumnRecord["types"] = {};
   const collations: NonNullable<ColumnRecord["collations"]> = {};
   const firstLoad: string[] = [];
   for (const table of new Set([
      ...recordTables(stored),
      ...recordTables(placed),
   ])) {
      const accepted = stored !== undefined && !storedFirst.has(table);
      const from =
         accepted && recordTables(stored).has(table)
            ? stored
            : recordTables(placed).has(table)
              ? placed
              : stored;
      if (from === stored && storedFirst.has(table)) firstLoad.push(table);
      const typed = from?.types?.[table];
      if (typed) types[table] = typed;
      const collated = from?.collations?.[table];
      if (collated) collations[table] = collated;
   }
   if (Object.keys(types).length === 0 && Object.keys(collations).length === 0)
      return undefined;
   return {
      types,
      ...(Object.keys(collations).length > 0 ? { collations } : {}),
      ...(firstLoad.length > 0 ? { firstLoad } : {}),
   };
}

/** A column whose entry a placement's record gives differently from the accepted one. */
export interface RecordConflict {
   table: string;
   column: string;
}

/**
 * Where a placement's record disagrees with the record an accepting publish
 * took, which is immutable: each column of a table both hold whose type or
 * collation differs, or which only one of them holds. The stored record is
 * kept; the disagreement is reported (`column-record-conflict`), never
 * dropped silently.
 */
export function recordConflicts(
   stored: ColumnRecord | undefined,
   placed: ColumnRecord | undefined,
): RecordConflict[] {
   if (!stored || !placed) return [];
   const storedFirst = new Set(stored.firstLoad ?? []);
   const conflicts: RecordConflict[] = [];
   const seen = new Set<string>();
   for (const kind of ["types", "collations"] as const) {
      for (const [table, theirs] of Object.entries(placed[kind] ?? {})) {
         const ours = stored[kind]?.[table];
         if (!ours || storedFirst.has(table)) continue;
         const mine = ours as Record<string, unknown>;
         const sent = theirs as Record<string, unknown>;
         for (const column of new Set([
            ...Object.keys(mine),
            ...Object.keys(sent),
         ])) {
            const key = columnKey(table, column);
            if (seen.has(key)) continue;
            if (
               !(column in mine) ||
               !(column in sent) ||
               mine[column] !== sent[column]
            ) {
               seen.add(key);
               conflicts.push({ table, column });
            }
         }
      }
   }
   return conflicts;
}

/**
 * The baseline a load stores: `compared` ({@link combineRecords}), with each
 * table the compiled model reads that it holds no types or no collations
 * for taken from what this load read (`read`). Each table so taken is
 * `firstLoad`, never silent, unless the load is an accepting publish (a
 * strict publish sent no record), whose own read is the baseline by
 * definition.
 */
export function completeBaseline(
   compared: ColumnRecord | undefined,
   read: ColumnRecord,
   accepting: boolean,
): ColumnRecord {
   const types = { ...(compared?.types ?? {}) };
   const collations = { ...(compared?.collations ?? {}) };
   const firstLoad = new Set(compared?.firstLoad ?? []);
   for (const [table, columns] of Object.entries(read.types)) {
      if (types[table]) continue;
      types[table] = columns;
      if (!accepting) firstLoad.add(table);
   }
   for (const [table, columns] of Object.entries(read.collations ?? {})) {
      if (collations[table]) continue;
      collations[table] = columns;
      if (!accepting) firstLoad.add(table);
   }
   return {
      types,
      ...(Object.keys(collations).length > 0 ? { collations } : {}),
      ...(firstLoad.size > 0 ? { firstLoad: [...firstLoad].sort() } : {}),
   };
}

/** `record` without `tables`, in its types, collations and `firstLoad`. */
export function withoutTables(
   record: ColumnRecord,
   tables: readonly string[],
): ColumnRecord {
   if (tables.length === 0) return record;
   const drop = new Set(tables);
   const keep = <T>(map: Record<string, T>) =>
      Object.fromEntries(Object.entries(map).filter(([t]) => !drop.has(t)));
   const collations = record.collations ? keep(record.collations) : undefined;
   const firstLoad = record.firstLoad?.filter((t) => !drop.has(t));
   return {
      types: keep(record.types),
      ...(collations && Object.keys(collations).length > 0
         ? { collations }
         : {}),
      ...(firstLoad && firstLoad.length > 0 ? { firstLoad } : {}),
   };
}

/**
 * The tables a placement's record names that the version does not declare
 * (`known`: what it read, and what its refused parts read): ignored with a
 * warning (`column-record-unused`), never run.
 */
export function unknownTables(
   placed: ColumnRecord,
   read: ColumnRecord,
   /** Tables known otherwise (`connection:table`): what a refused part read, the stored record's. */
   refusedTables: Iterable<string> = [],
): string[] {
   const known = recordTables(read);
   for (const table of refusedTables) known.add(table);
   return [...recordTables(placed)].filter((table) => !known.has(table));
}

/**
 * A file a version's tree may carry claiming to be its column record. It is
 * never read as one: the package's author writes the tree, so a record there
 * could be stale or forged. A load that finds it ignores it and says so
 * (`column-record-ignored`); a host sends the record in the placement request
 * instead (`columnRecord`).
 */
export const CARRIED_COLUMN_RECORD = "publisher.columns.json";

/** Whether a version's tree carries {@link CARRIED_COLUMN_RECORD}. */
export async function treeCarriesColumnRecord(
   versionPath: string,
): Promise<boolean> {
   const { stat } = await import("fs/promises");
   const { join } = await import("path");
   return stat(join(versionPath, CARRIED_COLUMN_RECORD)).then(
      (found) => found.isFile(),
      () => false,
   );
}

/** `<connection>:<table>`: a connection name, then a non-empty table key. */
const RECORD_KEY = /^[A-Za-z0-9_][A-Za-z0-9_.-]*:\S/;

/**
 * The `columnRecord` a placement request sends, checked: `types` maps each
 * `connection:table` to its columns' Malloy types, `collations` (optional)
 * each to its columns' collation or null. Undefined when absent; throws a
 * message for a 400 when it does not read, or a key is not
 * `<connection>:<table>`. `firstLoad` is the server's own mark: a request
 * sending it is refused. A key is only ever looked up in what the compiled
 * version reads ({@link unknownTables}), never run.
 */
export function placedColumnRecord(value: unknown): ColumnRecord | undefined {
   if (value === undefined || value === null) return undefined;
   const isObject = (v: unknown): v is Record<string, unknown> =>
      typeof v === "object" && v !== null && !Array.isArray(v);
   const mapOf = <T>(
      v: unknown,
      field: string,
      leaf: (x: unknown) => x is T,
   ): Record<string, Record<string, T>> => {
      if (!isObject(v)) {
         throw new Error(`\`columnRecord.${field}\` must be an object.`);
      }
      for (const [table, columns] of Object.entries(v)) {
         if (!RECORD_KEY.test(table)) {
            throw new Error(
               `\`columnRecord.${field}\` key ${JSON.stringify(table.slice(0, 80))} is not \`<connection>:<table>\`.`,
            );
         }
         if (!isObject(columns) || !Object.values(columns).every(leaf)) {
            throw new Error(
               `\`columnRecord.${field}["${table}"]\` must map each column to ${field === "types" ? "a type" : "a collation or null"}.`,
            );
         }
      }
      return v as Record<string, Record<string, T>>;
   };
   if (!isObject(value)) throw new Error("`columnRecord` must be an object.");
   const extra = Object.keys(value).filter(
      (k) => k !== "types" && k !== "collations",
   );
   if (extra.length > 0) {
      throw new Error(
         `\`columnRecord\` takes only \`types\` and \`collations\`, not ${extra.map((k) => `\`${k}\``).join(", ")}.`,
      );
   }
   const types = mapOf(
      value.types,
      "types",
      (x): x is string => typeof x === "string",
   );
   return value.collations === undefined
      ? { types }
      : {
           types,
           collations: mapOf(
              value.collations,
              "collations",
              (x): x is string | null => x === null || typeof x === "string",
           ),
        };
}
