// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query's result columns as a DuckDB origin types them, read at
 * load with `DESCRIBE`, which plans the query and reads no row.
 *
 * DuckDB to DuckDB: every type the copy can hold is kept as DuckDB spells
 * it, `HUGEINT`, `DECIMAL(p,s)`, `TIMESTAMP_NS`, lists, fixed arrays and
 * structs included. Only what Malloy cannot declare on a reader is refused,
 * each with a cast to `VARCHAR`: `MAP`, `UNION`, `ENUM`, `BLOB` and
 * `INTERVAL` (`docs/materialization.md`, "Columns with no Malloy basic
 * type").
 *
 * Collation: the copy lands in DuckLake, whose storage refuses collations,
 * so it compares every text column exactly. A DuckDB column under `NOCASE`,
 * `NOACCENT` or any other collation therefore compares differently once
 * extracted, as any origin's case- or accent-insensitive column does, and
 * needs `#(column) compare="exact"`. What decides a column's collation is
 * its own `COLLATE`, else the instance's `default_collation`. A column's
 * own is read from its table's definition when the column is a plain
 * projection of a table, and a file's columns carry none; any other text
 * column has the instance's default unless a `COLLATE` could reach it (in
 * the query's SQL, or in any table or view the instance holds), when it
 * reads as unknown.
 */

import type { Connection } from "@malloydata/malloy";
import type { ExtractDescribeColumn } from "../governance/ir/extract_query_shape";
import { DUCKDB_COLLATE_DEFINITIONS } from "../materialization/domain/collation";
import { duckDBInstanceOf, runAsInternalStatement } from "../duckdb_lockdown";
import { assertSingleSelect, serializeSQL } from "../single_select";
import {
   type DescribeDeadline,
   DescribeTimeoutError,
} from "./describe_timeout";
import type { OriginColumn, OriginType, TextComparison } from "./extract_types";

/** A parsed DuckDB type, as `DESCRIBE` spells it. */
export type DuckdbType =
   | { kind: "named"; name: string; text: string }
   | {
        kind: "struct";
        text: string;
        fields: { name: string; type: DuckdbType }[];
     }
   | { kind: "list"; text: string; element: DuckdbType; size?: number }
   | { kind: "opaque"; head: string; text: string };

/** Types Malloy cannot declare on a reader: refused, with a cast to text. */
const UNDECLARABLE = new Set(["MAP", "UNION", "ENUM", "BLOB", "INTERVAL"]);

/** Largest fixed array size a type may name (DuckDB's own limit). */
const MAX_ARRAY_SIZE = 100_000;

/** A cursor over a type string. */
class TypeReader {
   pos = 0;
   constructor(readonly s: string) {}
   skipSpace(): void {
      while (this.pos < this.s.length && /\s/.test(this.s[this.pos]))
         this.pos++;
   }
   peek(): string {
      this.skipSpace();
      return this.s[this.pos] ?? "";
   }
   expect(c: string): void {
      this.skipSpace();
      if (this.s[this.pos] !== c) {
         throw new Error(`expected ${c} at ${this.pos} in ${this.s}`);
      }
      this.pos++;
   }
   /** A balanced `( … )`, quotes respected, from the current `(`. */
   balanced(): string {
      this.skipSpace();
      const start = this.pos;
      let depth = 0;
      let quote: string | undefined;
      for (; this.pos < this.s.length; this.pos++) {
         const c = this.s[this.pos];
         if (quote) {
            if (c === quote) {
               if (this.s[this.pos + 1] === quote) this.pos++;
               else quote = undefined;
            }
            continue;
         }
         if (c === "'" || c === '"') quote = c;
         else if (c === "(") depth++;
         else if (c === ")" && --depth === 0) {
            this.pos++;
            return this.s.slice(start, this.pos);
         }
      }
      throw new Error(`unbalanced type ${this.s}`);
   }
   /** A field name: double-quoted, or a bare word. */
   name(): string {
      this.skipSpace();
      if (this.s[this.pos] === '"') {
         let out = "";
         this.pos++;
         while (this.pos < this.s.length) {
            const c = this.s[this.pos++];
            if (c === '"') {
               if (this.s[this.pos] === '"') {
                  out += '"';
                  this.pos++;
               } else return out;
            } else out += c;
         }
         throw new Error(`unterminated name in ${this.s}`);
      }
      const m = /^[^\s,()[\]]+/.exec(this.s.slice(this.pos));
      if (!m) throw new Error(`expected a name at ${this.pos} in ${this.s}`);
      this.pos += m[0].length;
      return m[0];
   }
}

/** One type from `r`, through its list and array suffixes. */
function readType(r: TypeReader): DuckdbType {
   r.skipSpace();
   const start = r.pos;
   const head = /^[A-Za-z_][A-Za-z0-9_]*(?: (?:WITH|WITHOUT) TIME ZONE)?/.exec(
      r.s.slice(r.pos),
   );
   if (!head) throw new Error(`expected a type at ${r.pos} in ${r.s}`);
   r.pos += head[0].length;
   const upper = head[0].toUpperCase();
   let t: DuckdbType;
   if (upper === "STRUCT" && r.peek() === "(") {
      r.expect("(");
      const fields: { name: string; type: DuckdbType }[] = [];
      while (r.peek() !== ")") {
         if (fields.length > 0) r.expect(",");
         const name = r.name();
         fields.push({ name, type: readType(r) });
      }
      r.expect(")");
      t = { kind: "struct", text: r.s.slice(start, r.pos).trim(), fields };
   } else if (r.peek() === "(") {
      r.balanced();
      const text = r.s.slice(start, r.pos).trim();
      t = UNDECLARABLE.has(upper)
         ? { kind: "opaque", head: upper, text }
         : { kind: "named", name: upper, text };
   } else {
      t = UNDECLARABLE.has(upper)
         ? { kind: "opaque", head: upper, text: head[0] }
         : { kind: "named", name: upper, text: head[0] };
   }
   while (r.peek() === "[") {
      r.expect("[");
      r.skipSpace();
      const size = /^\d+/.exec(r.s.slice(r.pos));
      if (size) {
         if (Number(size[0]) < 1 || Number(size[0]) > MAX_ARRAY_SIZE) {
            throw new Error(`an array size out of range in ${r.s}`);
         }
         r.pos += size[0].length;
      }
      r.expect("]");
      t = {
         kind: "list",
         text: r.s.slice(start, r.pos).trim(),
         element: t,
         ...(size ? { size: Number(size[0]) } : {}),
      };
   }
   return t;
}

/** `text`, a `DESCRIBE` column type, parsed. */
export function parseDuckdbType(text: string): DuckdbType {
   const r = new TypeReader(text);
   const t = readType(r);
   r.skipSpace();
   if (r.pos !== text.length) throw new Error(`trailing text in ${text}`);
   return t;
}

/** The cast an undeclarable DuckDB type takes. */
const TO_VARCHAR = {
   cast: '::"VARCHAR"',
   changesValues: true,
   note: "the extract holds the value's text, which a reader cannot compare or aggregate as the original type",
} as const;

/** `t` as an {@link OriginType}, each text leaf compared as `text` says. */
export function duckdbOriginType(
   t: DuckdbType,
   text: (top: boolean) => TextComparison,
   top = true,
): OriginType {
   switch (t.kind) {
      case "struct":
         return {
            kind: "struct",
            origin: t.text,
            fields: t.fields.map((f) => ({
               name: f.name,
               type: duckdbOriginType(f.type, text, false),
            })),
         };
      case "list":
         return {
            kind: "list",
            origin: t.text,
            element: duckdbOriginType(t.element, text, false),
            ...(t.size !== undefined ? { size: t.size } : {}),
         };
      case "opaque":
         return { kind: "unmapped", origin: t.text, fix: TO_VARCHAR };
      default:
         return {
            kind: "scalar",
            origin: t.text,
            duckdb: t.text,
            ...(t.name === "VARCHAR" ? { text: text(top) } : {}),
         };
   }
}

/** The collation a `COLLATE` names in column `column`'s definition, from a CREATE TABLE. */
export function columnCollationIn(
   createSql: string,
   column: string,
): string | undefined {
   const body = createSql.slice(createSql.indexOf("(") + 1);
   // Each column definition starts after a top-level comma.
   let depth = 0;
   let quote: string | undefined;
   let piece = "";
   const pieces: string[] = [];
   for (const c of body) {
      if (quote) {
         if (c === quote) quote = undefined;
      } else if (c === "'" || c === '"') quote = c;
      else if (c === "(") depth++;
      else if (c === ")") {
         if (depth === 0) {
            pieces.push(piece);
            break;
         }
         depth--;
      } else if (c === "," && depth === 0) {
         pieces.push(piece);
         piece = "";
         continue;
      }
      piece += c;
   }
   for (const p of pieces) {
      const m = /^\s*("(?:[^"]|"")*"|[^\s"]+)/.exec(p);
      if (!m) continue;
      const name = m[1].startsWith('"')
         ? m[1].slice(1, -1).replace(/""/g, '"')
         : m[1];
      if (name.toLowerCase() !== column.toLowerCase()) continue;
      const c = /\bCOLLATE\s+("(?:[^"]|"")*"|[A-Za-z0-9_.]+)/i.exec(p);
      return c ? c[1].replace(/^"|"$/g, "") : undefined;
   }
   return undefined;
}

/**
 * How a DuckDB collation changes equality, as a finding's reason says it:
 * `nocase` ignores case, `noaccent` accents, and any other (an ICU locale,
 * `nfc`) compares under rules the copy's exact comparison does not keep.
 */
export function collationReason(collation: string): string {
   const parts = collation.toLowerCase().split(".");
   const ignores = [
      ...(parts.includes("nocase") ? ["case"] : []),
      ...(parts.includes("noaccent") ? ["accents"] : []),
   ];
   return ignores.length > 0
      ? `compares under the collation ${collation}, which ignores ${ignores.join(" and ")}`
      : `compares under the collation ${collation}`;
}

/** A native DuckDB connection: one the describe opens for itself. */
export interface NativeDuckdbConnection {
   run(sql: string): Promise<unknown>;
   runAndReadAll(
      sql: string,
   ): Promise<{ getRowObjectsJson(): Record<string, unknown>[] }>;
   interrupt(): void;
   closeSync(): void;
}

/**
 * The native instance `connection` runs on: its own (a shareable
 * connection's private primary) or the one its share key holds. Undefined
 * when it has none that can open a connection.
 */
function nativeInstanceOf(
   connection: Connection,
): { connect(): Promise<NativeDuckdbConnection> } | undefined {
   const instance =
      (connection as unknown as { ownedInstance?: unknown }).ownedInstance ??
      duckDBInstanceOf(connection);
   return instance !== null &&
      typeof instance === "object" &&
      typeof (instance as { connect?: unknown }).connect === "function"
      ? (instance as { connect(): Promise<NativeDuckdbConnection> })
      : undefined;
}

/** A SQL identifier, quoted. */
function quoted(name: string): string {
   return `"${name.replace(/"/g, '""')}"`;
}

/**
 * The `DESCRIBE` of `sql` (already checked as one SELECT) on a connection
 * the describe opens for itself on `connection`'s instance, in the same
 * catalog, schema and search path, so names resolve as the query's would.
 * When it outlasts the budget, that connection, and only it, is interrupted:
 * nothing another caller runs on the shared connection is touched. Throws
 * when `connection` has no native instance to open one on: a describe that
 * could not be stopped never runs.
 */
export async function describeOnOwnConnection(
   connection: Connection,
   sql: string,
   deadline: DescribeDeadline,
): Promise<Record<string, unknown>[]> {
   await deadline.bound(
      "the connection's setup",
      Promise.resolve(
         (connection as unknown as { setup?: () => Promise<void> }).setup?.(),
      ),
   );
   const [where] = await deadline.bound(
      "the connection's context",
      rows(
         connection,
         "SELECT current_database() AS d, current_schema() AS s, current_setting('search_path') AS p",
      ),
   );
   const instance = nativeInstanceOf(connection);
   if (!instance) {
      throw new Error(
         "its DuckDB connection has no native instance to describe on, so a describe that outlasts its budget could not be stopped",
      );
   }
   const own = await deadline.bound("the connection", instance.connect());
   let pending: Promise<unknown> = Promise.resolve();
   try {
      await own.run(
         `USE ${quoted(String(where?.d ?? ""))}.${quoted(String(where?.s ?? ""))}`,
      );
      await own.run(`SET search_path = ${literal(String(where?.p ?? ""))}`);
      const described = own
         .runAndReadAll(`DESCRIBE ${sql}`)
         .then((r) => r.getRowObjectsJson());
      pending = described.catch(() => undefined);
      return await deadline.bound("the describe", described);
   } catch (err) {
      if (err instanceof DescribeTimeoutError) {
         try {
            own.interrupt();
         } catch {
            // Nothing running to interrupt.
         }
      }
      throw err;
   } finally {
      // Closed once whatever runs on it has settled, never under it.
      void pending.finally(() => {
         try {
            own.closeSync();
         } catch {
            // Already closed.
         }
      });
   }
}

/** Rows of Publisher's own statement on a DuckDB connection, past its lockdown gate. */
async function rows(
   connection: Connection,
   sql: string,
): Promise<Record<string, unknown>[]> {
   const r = await runAsInternalStatement(sql, () =>
      connection.runSQL(sql, { rowLimit: 100_000 }),
   );
   return (r as { rows?: Record<string, unknown>[] }).rows ?? [];
}

/**
 * Throws unless `sql` is exactly one SELECT, by Publisher's lockdown parse
 * (`single_select.ts`: DuckDB's own parser, the connector's statement
 * separator refused, introspection names refused), before anything runs it.
 */
export async function assertDuckdbOneSelect(
   connectionName: string,
   sql: string,
): Promise<void> {
   try {
      await assertSingleSelect(
         connectionName,
         sql,
         "locked-down DuckDB connection",
      );
   } catch (err) {
      throw new Error(
         `the extract query is not one SELECT: ${err instanceof Error ? err.message : String(err)}`,
      );
   }
}

/**
 * The first file, or name that is not a catalog entry, `sql` reads, by
 * DuckDB's own parse: a table function (`read_csv`, `read_parquet`,
 * `read_text`, `glob`, …), which reads at bind to learn its columns; a table
 * whose name, any part of it, or its parts joined with dots names a file
 * (`FROM 'x.csv'`, `FROM x.csv`, `FROM "x"."csv"`); or, when `isCatalogEntry`
 * is given, any other table that is neither one of the query's own `WITH`
 * names nor a table or view the catalog lists, which DuckDB would try as a
 * file. Undefined when it reads none. Throws when the SQL does not parse, or
 * nests deeper than the walk reads: a query it cannot read whole is refused,
 * never passed.
 */
export async function duckdbFileReadIn(
   sql: string,
   isCatalogEntry?: (parts: readonly string[]) => Promise<boolean>,
): Promise<string | undefined> {
   const { reads, ctes } = await readsIn(sql);
   const tables: string[][] = [];
   for (const r of reads) {
      if (r.kind === "function") return `the table function ${r.name}`;
      if (r.parts.some(nameIsFile) || nameIsFile(r.parts.join("."))) {
         return r.parts.join(".");
      }
      tables.push(r.parts);
   }
   if (!isCatalogEntry) return undefined;
   for (const parts of tables) {
      if (parts.length === 1 && ctes.has(parts[0].toLowerCase())) continue;
      if (!(await isCatalogEntry(parts))) return parts.join(".");
   }
   return undefined;
}

/**
 * Every table `sql` reads, each by its parts as written, by DuckDB's parse
 * (whose grammar is Postgres's): none of the query's own `WITH` names, and
 * no table function. Throws when the SQL does not parse or nests deeper
 * than the walk reads.
 */
export async function tablesReadIn(sql: string): Promise<string[][]> {
   const { reads, ctes } = await readsIn(sql);
   return reads.flatMap((r) =>
      r.kind === "table" &&
      !(r.parts.length === 1 && ctes.has(r.parts[0].toLowerCase()))
         ? [r.parts]
         : [],
   );
}

type ParsedRead =
   | { readonly kind: "function"; readonly name: string }
   | { readonly kind: "table"; readonly parts: string[] };

/** What `sql` reads, in its parse's order, and its `WITH` names (lowercased). */
async function readsIn(
   sql: string,
): Promise<{ reads: ParsedRead[]; ctes: Set<string> }> {
   const parsed = await serializeSQL(sql);
   if (parsed.error || parsed.statements === undefined) {
      throw new Error(parsed.errorMessage ?? "the SQL does not parse");
   }
   const ctes = new Set<string>();
   const reads: ParsedRead[] = [];
   const walk = (node: unknown, depth: number): void => {
      if (depth > 10_000) {
         throw new Error("the SQL nests deeper than its check reads");
      }
      if (Array.isArray(node)) {
         for (const n of node) walk(n, depth + 1);
         return;
      }
      if (node === null || typeof node !== "object") return;
      const n = node as Record<string, unknown>;
      const map = (n.cte_map as { map?: unknown } | undefined)?.map;
      if (Array.isArray(map)) {
         for (const entry of map) {
            const key = (entry as { key?: unknown } | null)?.key;
            if (typeof key === "string") ctes.add(key.toLowerCase());
         }
      }
      if (n.type === "TABLE_FUNCTION") {
         const fn = (n.function as { function_name?: unknown } | undefined)
            ?.function_name;
         reads.push({ kind: "function", name: String(fn) });
      } else if (n.type === "BASE_TABLE") {
         reads.push({
            kind: "table",
            parts: [n.catalog_name, n.schema_name, n.table_name].filter(
               (x): x is string => typeof x === "string" && x !== "",
            ),
         });
      }
      for (const v of Object.values(n)) walk(v, depth + 1);
   };
   walk(parsed.statements, 0);
   return { reads, ctes };
}

/** A SQL string literal. */
function literal(s: string): string {
   return `'${s.replace(/'/g, "''")}'`;
}

/** A URL's scheme. */
export const URL_SCHEME = /^[a-z][a-z0-9+.-]*:\/\//i;
const FILE_EXTENSION =
   /\.(parquet|csv|tsv|json|jsonl|ndjson|xlsx|txt|gz|zst|arrow|avro)$/i;
/** A glob's characters. */
export const GLOB_CHARS = /[*?[\]{}]/;

/** Whether one name names a file or a URL. */
function nameIsFile(name: string): boolean {
   return (
      URL_SCHEME.test(name) ||
      /[\\/]/.test(name) ||
      GLOB_CHARS.test(name) ||
      FILE_EXTENSION.test(name)
   );
}

/**
 * Whether a DuckDB `.table()` path names a file (or a URL) rather than a
 * table: the path as written, any part of it, or its parts joined with dots
 * unquoted, as DuckDB's replacement scan joins `"x"."csv"` into `x.csv`.
 */
export function namesFile(tablePath: string): boolean {
   if (nameIsFile(tablePath)) return true;
   const parts = tableParts(tablePath);
   return parts.some(nameIsFile) || nameIsFile(parts.join("."));
}

/** The file path a `.table()` path reads, its quoted parts joined unquoted. */
export function filePathOf(tablePath: string): string {
   return /["`]/.test(tablePath) ? tableParts(tablePath).join(".") : tablePath;
}

/** A table path's parts, unquoted: `db.schema.t` → [db, schema, t]. */
export function tableParts(path: string): string[] {
   const parts = path.match(/"(?:[^"]|"")*"|[^.]+/g) ?? [path];
   return parts.map((p) =>
      p.startsWith('"') ? p.slice(1, -1).replace(/""/g, '"') : p.trim(),
   );
}

/**
 * Each output column of `sql` (Malloy's compiled SQL for a DuckDB origin) as
 * `DESCRIBE` types it on `connection`, with the collation each text column
 * keeps in the copy. `shapes` are the query's IR, by output name.
 */
export async function describeDuckdbColumns(
   connection: Connection,
   sql: string,
   shapes: ReadonlyMap<string, ExtractDescribeColumn>,
   deadline: DescribeDeadline,
): Promise<OriginColumn[]> {
   await assertDuckdbOneSelect(connection.name, sql);
   // DESCRIBE of the checked statement itself, never wrapped: it plans the
   // query and reads no row, on a connection of the describe's own.
   const described = await describeOnOwnConnection(connection, sql, deadline);
   const [setting] = await deadline.bound(
      "the collation read",
      rows(connection, "SELECT current_setting('default_collation') AS c"),
   );
   const instanceDefault = String(setting?.c ?? "").trim();
   const [defs] = await deadline.bound(
      "the collation read",
      rows(connection, DUCKDB_COLLATE_DEFINITIONS),
   );
   // A COLLATE that could reach a column the table read cannot place.
   const collateReachable =
      /\bcollate\b/i.test(sql) || Number(defs?.n ?? 1) !== 0;

   const tableSql = new Map<string, Promise<string | undefined>>();
   const definitionOf = (path: string) => {
      let p = tableSql.get(path);
      if (!p) {
         const parts = tableParts(path);
         const name = parts[parts.length - 1];
         const where = [
            `table_name = ${literal(name)}`,
            ...(parts.length >= 2
               ? [`schema_name = ${literal(parts[parts.length - 2])}`]
               : []),
            ...(parts.length >= 3
               ? [`database_name = ${literal(parts[parts.length - 3])}`]
               : []),
         ].join(" AND ");
         p = rows(connection, `SELECT sql FROM duckdb_tables() WHERE ${where}`)
            .then((r) =>
               r.length === 1 && typeof r[0].sql === "string"
                  ? (r[0].sql as string)
                  : undefined,
            )
            .catch(() => undefined);
         tableSql.set(path, p);
      }
      return p;
   };
   const under = (collation: string): TextComparison =>
      /^(binary)?$/i.test(collation)
         ? { kind: "bytewise" }
         : { kind: "equality", reason: collationReason(collation) };

   const out: OriginColumn[] = [];
   for (const row of described) {
      const name = String(row.column_name);
      const shape = shapes.get(name);
      const parsed = parseDuckdbType(String(row.column_type));
      let comparison: TextComparison;
      const projection =
         shape?.projection?.kind === "table" ? shape.projection : undefined;
      const definition =
         projection && !namesFile(projection.tablePath)
            ? await deadline.bound(
                 "the collation read",
                 definitionOf(projection.tablePath),
              )
            : undefined;
      if (projection && namesFile(projection.tablePath)) {
         // A file's columns carry no COLLATE: the instance's default applies.
         comparison = under(instanceDefault);
      } else if (definition !== undefined && projection) {
         comparison = under(
            columnCollationIn(definition, projection.column) ?? instanceDefault,
         );
      } else if (collateReachable) {
         comparison = {
            kind: "unknown",
            reason:
               "a COLLATE in the query or in a table it may read could apply, and the column is not a plain projection of a table",
         };
      } else {
         comparison = under(instanceDefault);
      }
      out.push({
         name,
         type: duckdbOriginType(parsed, () => comparison),
         ...(shape?.code !== undefined ? { code: shape.code } : {}),
      });
   }
   return out;
}
