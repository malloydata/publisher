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
import { runAsInternalStatement } from "../duckdb_lockdown";
import { assertSingleSelect, serializeSQL } from "../single_select";
import type { DescribeDeadline } from "./describe_timeout";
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
         const name = r.name();
         fields.push({ name, type: readType(r) });
         if (r.peek() === ",") r.expect(",");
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
      if (size) r.pos += size[0].length;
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
 * The first file `sql` reads, by DuckDB's own parse: a table function
 * (`read_csv`, `read_parquet`, `read_text`, `glob`, …), which reads at bind
 * to learn its columns, or a table named by a file path (`FROM 'x.csv'`);
 * undefined when it reads none, or does not parse (the describe then
 * refuses it).
 */
export async function duckdbFileReadIn(
   sql: string,
): Promise<string | undefined> {
   const parsed = await serializeSQL(sql);
   let found: string | undefined;
   const walk = (node: unknown, depth: number): void => {
      if (found !== undefined || depth > 10_000) return;
      if (Array.isArray(node)) {
         for (const n of node) walk(n, depth + 1);
         return;
      }
      if (node === null || typeof node !== "object") return;
      const n = node as Record<string, unknown>;
      if (n.type === "TABLE_FUNCTION") {
         const fn = (n.function as { function_name?: unknown } | undefined)
            ?.function_name;
         found = `the table function ${String(fn)}`;
         return;
      }
      if (
         n.type === "BASE_TABLE" &&
         typeof n.table_name === "string" &&
         namesFile(n.table_name)
      ) {
         found = n.table_name;
         return;
      }
      for (const v of Object.values(n)) walk(v, depth + 1);
   };
   walk(parsed.statements, 0);
   return found;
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

/** Whether a DuckDB `.table()` path names a file (or a URL) rather than a table. */
export function namesFile(tablePath: string): boolean {
   return (
      URL_SCHEME.test(tablePath) ||
      /[\\/]/.test(tablePath) ||
      GLOB_CHARS.test(tablePath) ||
      FILE_EXTENSION.test(tablePath)
   );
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
   // query and reads no row. As the caller's SQL, under the lockdown gate.
   const described = await deadline.bound(
      "the describe",
      connection
         .runSQL(`DESCRIBE ${sql}`, { rowLimit: 100_000 })
         .then((r) => (r as { rows?: Record<string, unknown>[] }).rows ?? []),
   );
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
