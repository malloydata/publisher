// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The SQL text of a table load (storage_table_load.ts runs it): the reader
 * call for an object, the layout a load writes and the schema contract that
 * refuses it, the stage-to-table statements of a merge or a replace, and the
 * row-width arithmetic that sizes a keyless compare. Pure: no session.
 */

import { BadRequestError } from "../../errors";
import { escapeSQL } from "../duckdb/duckdb_session_setup";
import { quoteIdentifier } from "../core/quoting";
import { STORAGE_DIALECT } from "../materialization/domain/dialect";
import { losslessWidening } from "../materialization/domain/lossless_widening";
import { nullSafeKeyMatch } from "../materialization/domain/key_match";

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

export const IDENT = /^[A-Za-z_][A-Za-z0-9_]*$/;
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

export interface Column {
   name: string;
   type: string;
   notNull?: boolean;
}

/** A column of the table a load writes, as the load's statements read it. */
export interface LoadColumn {
   /** The table's spelling when it has the column, else the objects'. */
   name: string;
   /** The table's type when it has the column, else the objects'. */
   type: string;
   inStage: boolean;
   inTable: boolean;
}

/** The columns a load settles on once the objects are checked against the table. */
export interface LoadLayout {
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

export const STAGE = quoteIdentifier("__publisher_stage", STORAGE_DIALECT);
export const CHANGES = quoteIdentifier("__publisher_changes", STORAGE_DIALECT);
/** The keys of the staged rows dropped as stale, which a replace must not delete. */
export const STALE = quoteIdentifier("__publisher_stale", STORAGE_DIALECT);
/** Reserved for the load's own columns; a column of the objects may not start with it. */
export const HELPER_PREFIX = "__publisher_";

export const q = (name: string) => quoteIdentifier(name, STORAGE_DIALECT);
export const quotedList = (values: readonly string[]) =>
   values.map((v) => `'${escapeSQL(v)}'`).join(", ");
/** DuckDB matches names by ASCII case, so a collision is judged the same way. */
export const fold = (name: string) =>
   name.replace(/[A-Z]/g, (c) => c.toLowerCase());
export const readObjects = (uris: readonly string[], options: string[] = []) =>
   `read_parquet(${[`[${quotedList(uris)}]`, NO_HIVE, ...options].join(", ")})`;
/** The objects read as one table: a column an object lacks is NULL, and one they type differently takes the type that holds both. */
export const readObjectsByName = (
   uris: readonly string[],
   options: string[] = [],
) => readObjects(uris, ["union_by_name = true", ...options]);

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

export function contractRefusal(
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
export interface SchemaShape {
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

/** `parquet_schema`'s words for a timestamp in nanoseconds and in UTC. */
const UTC_NANOSECONDS = /isAdjustedToUTC=1\b.*NANOS=NanoSeconds/;

/** Whether no element, nested or not, has a type a load stores as another (ducklake_column_types.ts). */
export const storedAsRead = (shapes: readonly SchemaShape[]): boolean =>
   !shapes.some((s) =>
      s.kinds.some((k) => isNullTyped(k) || UTC_NANOSECONDS.test(k ?? "")),
   );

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

/** The columns a first load creates a table with, and a define: the keys in request order, then the objects' other columns. */
export function writtenColumns(layout: LoadLayout): Column[] {
   return [
      ...layout.keys.map((name, i) => ({ name, type: layout.keyTypes[i] })),
      ...layout.columns
         .filter((c) => c.inStage)
         .map(({ name, type }) => ({ name, type })),
   ];
}

/** Names every table column, a bare NULL for those the objects lack: here DuckDB types it as the column (in a temp table, INTEGER) and no DEFAULT fills it. */
export function insertInto(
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

/** The passes a keyless compare runs: its rows' bytes over the budget, and one (with no filter) when they fit. */
export const comparePasses = (rowBytes: number, rows: number, budget: number) =>
   Math.max(1, Math.ceil((rowBytes * rows) / budget));

/** `column IN (…)` over a scope's values, each cast to the scope's type; not true for a NULL column. */
export const inScope = (
   scope: NonNullable<LoadLayout["scope"]>,
   column: string,
): string =>
   `${column} IN (${scope.values
      .map((v) => `CAST('${escapeSQL(v)}' AS ${scope.type})`)
      .join(", ")})`;

/** The join condition of the stage (`__s`) to the table (`__t`) on plain `=` of the keys. */
export const keyJoin = (keys: readonly string[]) =>
   keys.map((k) => `__s.${q(k)} = __t.${q(k)}`).join(" AND ");
