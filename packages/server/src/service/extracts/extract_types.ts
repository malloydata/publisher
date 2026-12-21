// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The conversion rule of an extract, as pure functions over what an origin's
 * describe read: each column's origin type as a tree ({@link OriginType}),
 * judged into the DuckDB type that holds every value exactly, and the
 * findings that refuse a column no DuckDB type holds, a numeric with no fixed
 * scale, and text whose comparison changes once it compares bytes.
 *
 * Text is judged per leaf, by path: `name`, `rec.field`, `tags[]`,
 * `items[].sku`. A leaf that compares differently for equality (a
 * nondeterministic collation, `citext`, `character(n)`, BigQuery `und:ci`),
 * or that the describe could not read, is refused until its column is
 * declared `#(column) compare="exact"` (the declaration covers every text
 * value in the column, a record's and an array's included); a leaf whose
 * equality is unchanged but whose sort order differs gets a notice
 * (`ExtractNotice`), never a finding, unless the column is declared exact.
 */

import { identifier } from "../core/malloy_text";
import { quoteIdentifier } from "../core/quoting";
import {
   castAndCompareFix,
   castFix,
   compareExactFix,
   type ExtractFinding,
   type ExtractNotice,
   type ExtractFix,
   type ExtractTarget,
   targetFields,
   targetText,
} from "./extract_findings";

/** How a text leaf compares at the origin, as a byte-wise copy changes it. */
export type TextComparison =
   /** Byte for byte, as DuckDB compares: nothing changes. */
   | { readonly kind: "bytewise" }
   /** Equality unchanged, sort order differs: `collation` orders it at the origin. */
   | { readonly kind: "order"; readonly collation: string }
   /** Equality changes: `reason` says how (a collation, a type). */
   | { readonly kind: "equality"; readonly reason: string }
   /** Not determined: `reason` says why. */
   | { readonly kind: "unknown"; readonly reason: string }
   /**
    * Compares in a way no `compare=` value declares (Snowflake's `-pi`,
    * punctuation-insensitive, under `collation`): refused even when the
    * column is declared exact (`extract-collation-unsupported`).
    */
   | { readonly kind: "unsupported"; readonly collation: string };

/** A cast that maps an unmapped column, as Malloy text after the expression. */
export interface OriginCast {
   /**
    * The Malloy cast, `::"text"`; with {@link template}, the conversion's
    * name for a message (`st_aswkt`).
    */
   readonly cast: string;
   /**
    * A Malloy expression written in place of a suffix cast, `{}` standing for
    * the column (`st_aswkt!string({})`): a conversion no cast spells.
    */
   readonly template?: string;
   /** Whether the cast changes values (rounds, drops a zone): the author's call. */
   readonly changesValues: boolean;
   readonly note?: string;
}

/** One column of an extract query's result, as its origin types it. */
export type OriginType =
   | {
        readonly kind: "scalar";
        /** The origin's own name for the type: `numeric(12,2)`, `cidom`, `INT64`. */
        readonly origin: string;
        /** The DuckDB type that holds every value exactly. */
        readonly duckdb: string;
        /** For text, how it compares. */
        readonly text?: TextComparison;
        /**
         * For text that compares differently for equality, a cast that makes
         * it compare byte-wise as the origin compares it (`character(n)`
         * as text): offered before `#(column) compare="exact"`.
         */
        readonly textCast?: OriginCast;
        /**
         * For text that compares differently and that no cast can make
         * compare as the origin does, what acknowledging it as exact loses:
         * the note of its `compare="exact"` fix.
         */
        readonly exactNote?: string;
     }
   | {
        /** A type no DuckDB type holds exactly. */
        readonly kind: "unmapped";
        readonly origin: string;
        readonly fix?: OriginCast;
     }
   | {
        /** A Postgres `numeric` with no fixed scale. */
        readonly kind: "unconstrained";
        readonly origin: string;
        /** What makes it unconstrained: `a bare numeric column`, `avg`, … */
        readonly reason: string;
        /**
         * The cast that fixes it when one fits better than
         * `numeric(38,9)` (a wide sum keeps its scale).
         */
        readonly fix?: OriginCast;
     }
   | {
        readonly kind: "list";
        readonly origin: string;
        readonly element: OriginType;
        /** A fixed-size array's length (DuckDB `INTEGER[3]`). */
        readonly size?: number;
     }
   | {
        readonly kind: "struct";
        readonly origin: string;
        readonly fields: readonly {
           readonly name: string;
           readonly type: OriginType;
        }[];
     };

/** How one text leaf of a column compares, and whether its column is declared exact. */
export interface ExtractStringPath {
   /** `name`, `rec.field`, `tags[]`. */
   readonly path: string;
   readonly comparison: TextComparison;
   /** Whether its column is declared `#(column) compare="exact"`. */
   readonly acknowledged: boolean;
}

/** One output column of an extract, described. */
export interface ExtractDescribedColumn {
   readonly name: string;
   /** The origin's type, as the origin names it. */
   readonly originType: string;
   /**
    * The DuckDB type the extract stores the column as, which holds every
    * value exactly; absent when an error finding refuses the column.
    */
   readonly duckdbType?: string;
   /** Each text leaf of the column and how it compares at the origin. */
   readonly strings: readonly ExtractStringPath[];
}

/** What the describe says of an extract query: its columns, and its findings. */
export interface ExtractDescription {
   readonly columns: readonly ExtractDescribedColumn[];
   readonly findings: readonly ExtractFinding[];
   /** What refuses nothing: each a `warn` package warning at load, never a finding. */
   readonly notices: readonly ExtractNotice[];
}

/** Where the extract is declared, and what it acknowledges. */
export interface ExtractContext {
   /** The origin connection's name, for messages. */
   readonly connectionName: string;
   readonly file?: string;
   /** The extract's target, as the plan names it. */
   readonly target?: ExtractTarget;
   /** The output columns declared `#(column) compare="exact"`. */
   readonly exactCompare: readonly string[];
}

/** One described column, before judging: its name, type and Malloy text. */
export interface OriginColumn {
   readonly name: string;
   readonly type: OriginType;
   /** The Malloy text the column was written as, for a cast fix. */
   readonly code?: string;
}

/** Output column `name` of type `type`, with the Malloy text its shape records. */
export function originColumn(
   name: string,
   type: OriginType,
   shape: { readonly code?: string } | undefined,
): OriginColumn {
   return {
      name,
      type,
      ...(shape?.code !== undefined ? { code: shape.code } : {}),
   };
}

/**
 * What a cast does to a value: keeps it as text, as a decimal, as a double,
 * or as a timestamp at the cast's precision.
 */
export type CastFamily = "text" | "numeric" | "float" | "timestamp";

/** Widest DECIMAL DuckDB holds. */
export const DUCKDB_MAX_PRECISION = 38;

/** DuckDB's `DECIMAL(p,s)`, or undefined when DuckDB cannot hold it. */
export function decimalType(p: number, s: number): string | undefined {
   return Number.isInteger(p) &&
      Number.isInteger(s) &&
      p >= 1 &&
      p <= DUCKDB_MAX_PRECISION &&
      s >= 0 &&
      s <= p
      ? `DECIMAL(${p},${s})`
      : undefined;
}

/** The fix that casts a value to the origin's text type `type`. */
export function textCastFix(type: string, note?: string): OriginCast {
   return {
      cast: `::"${type}"`,
      changesValues: true,
      note:
         note ?? "the extract holds the cast's values, not the original type",
   };
}

/** The error a describe throws for SQL its origin reads as more, or other, than one SELECT. */
export function notOneSelect(detail: string): Error {
   return new Error(`the extract query is not one SELECT: ${detail}`);
}

/** The DuckDB type of `t`, or undefined when any part of it is unmapped. */
export function duckdbTypeOf(t: OriginType): string | undefined {
   switch (t.kind) {
      case "scalar":
         return t.duckdb;
      case "list": {
         const element = duckdbTypeOf(t.element);
         if (element === undefined) return undefined;
         return `${element}[${t.size ?? ""}]`;
      }
      case "struct": {
         const members: string[] = [];
         for (const f of t.fields) {
            const m = duckdbTypeOf(f.type);
            if (m === undefined) return undefined;
            // Always quoted: a bare `order` or `select` does not parse.
            members.push(`${quoteIdentifier(f.name, "duckdb")} ${m}`);
         }
         return `STRUCT(${members.join(", ")})`;
      }
      default:
         return undefined;
   }
}

/**
 * The head a suffix cast of Malloy `code` is written on: `code` when it is a
 * name (quoted or not) or a call, `(code)` otherwise.
 */
export function castHead(code: string): string {
   return /^(?:[A-Za-z_][\w.]*|`(?:[^`\\]|\\.)*`)(\([^()]*\))?$/.test(code)
      ? code
      : `(${code})`;
}

/**
 * A column's Malloy text: its own code, else its name as Malloy reads it,
 * quoted when it is no bare name (`order date`, a keyword such as `select`).
 */
export function columnCode(column: {
   readonly name: string;
   readonly code?: string;
}): string {
   return column.code ?? identifier(column.name);
}

/** Malloy text `code` with `cast` applied: its template, or its suffix cast. */
function castText(code: string, cast: OriginCast): string {
   // A function replacement: `code` is inserted as written, never read as
   // a replacement pattern (`$&`, `$1`).
   if (cast.template !== undefined) {
      return cast.template.replace("{}", () => code);
   }
   return `${castHead(code)}${cast.cast}`;
}

/** The cast a 128-bit integer column takes: the BIGINT an extract holds integers as. */
const HUGEINT_FIX: OriginCast = {
   cast: '::"bigint"',
   changesValues: true,
   note: "the extract holds the value as a BIGINT, since DuckLake holds no 128-bit integer exactly; a value outside BIGINT's range cannot be held",
};

/** The fix a numeric with no fixed scale takes when nothing fixes one. */
const UNCONSTRAINED_NUMERIC_FIX: OriginCast = {
   cast: '::"numeric(38,9)"',
   changesValues: true,
   note: "rounds to 9 decimal places at the origin; pick the scale the values need",
};

interface Leaf {
   readonly path: string;
   readonly type: OriginType;
}

/** Every leaf of `t`, with its path under `path`. */
function leavesOf(t: OriginType, path: string, out: Leaf[] = []): Leaf[] {
   if (t.kind === "list") return leavesOf(t.element, `${path}[]`, out);
   if (t.kind === "struct") {
      for (const f of t.fields) leavesOf(f.type, `${path}.${f.name}`, out);
      return out;
   }
   out.push({ path, type: t });
   return out;
}

/**
 * The fix for an unmapped member at `path` of column `column`: select the
 * member as its own column, cast. No edit kind removes a column, so the
 * note says the column itself must still be taken out. A member under an
 * array has no query column of its own, so no edit fixes it: undefined, and
 * the finding's fix is empty (a refusal a host rejects a publish for), with
 * the advice in its `why`. No fix this module returns has empty `edits`.
 */
function memberFix(
   target: ExtractTarget | undefined,
   column: string,
   path: string,
   fix: OriginCast,
): ExtractFix | undefined {
   if (path.includes("[]")) return undefined;
   const own = path.replace(/\./g, "_");
   return castFix(
      target,
      own,
      castText(path.split(".").map(identifier).join("."), fix),
      true,
      `adds the member as its own column, ${own}; it does not remove ${column}, which still refuses the extract until it is taken out of the query${fix.note ? `; ${fix.note}` : ""}`,
   );
}

/**
 * The findings and description of `columns`, under `ctx`: an unmapped or
 * unconstrained leaf refuses its column (a cast fix when the leaf is the
 * column itself); a text leaf that compares differently for equality, or
 * unknown, refuses it until its column is declared exact; a text leaf with
 * a different sort order gets a notice, never a finding, unless its column
 * is declared exact.
 */
export function judgeExtractColumns(
   columns: readonly OriginColumn[],
   ctx: ExtractContext,
): ExtractDescription {
   const exact = new Set(ctx.exactCompare);
   const findings: ExtractFinding[] = [];
   const notices: ExtractNotice[] = [];
   const out: ExtractDescribedColumn[] = [];
   const at = (column: string) => ({
      ...(ctx.file !== undefined ? { file: ctx.file } : {}),
      ...targetFields(ctx.target),
      column,
   });
   const where = ctx.target !== undefined ? `${targetText(ctx.target)}.` : "";
   for (const column of columns) {
      let refused = false;
      const strings: ExtractStringPath[] = [];
      for (const leaf of leavesOf(column.type, column.name)) {
         // No describer may store a 128-bit integer: DuckLake writes one as a
         // double. Refused, with a cast to BIGINT.
         const t: OriginType =
            leaf.type.kind === "scalar" && /^U?HUGEINT$/i.test(leaf.type.duckdb)
               ? {
                    kind: "unmapped",
                    origin: leaf.type.origin,
                    fix: HUGEINT_FIX,
                 }
               : leaf.type;
         const top = leaf.path === column.name;
         if (t.kind === "unmapped") {
            refused = true;
            const member =
               t.fix && !top
                  ? memberFix(ctx.target, column.name, leaf.path, t.fix)
                  : undefined;
            const fix: ExtractFix[] = !t.fix
               ? []
               : top
                 ? [
                      castFix(
                         ctx.target,
                         column.name,
                         castText(columnCode(column), t.fix),
                         t.fix.changesValues,
                         t.fix.note,
                      ),
                   ]
                 : member
                   ? [member]
                   : [];
            const advice =
               t.fix && !top && !member
                  ? `; no edit can cast a member inside an array: cast it in the origin's SQL (${t.fix.template ?? t.fix.cast}), or leave ${column.name} out of the query${t.fix.note ? `; ${t.fix.note}` : ""}`
                  : "";
            findings.push({
               code: "extract-type-unmapped",
               severity: "error",
               location: at(leaf.path),
               message: `${where}${leaf.path} is ${t.origin} on ${ctx.connectionName}; no DuckDB type holds it exactly`,
               why: `an extract must hold every value exactly${advice}`,
               fix,
            });
         } else if (t.kind === "unconstrained") {
            refused = true;
            const numericFix = t.fix ?? UNCONSTRAINED_NUMERIC_FIX;
            findings.push({
               code: "extract-numeric-unconstrained",
               severity: "error",
               location: at(leaf.path),
               message: `${where}${leaf.path} is ${t.reason} on ${ctx.connectionName}; no DECIMAL of a fixed scale is sure to hold it`,
               why: "an extract stores a numeric as a DECIMAL of fixed precision and scale, which the origin does not give this column",
               fix: top
                  ? [
                       castFix(
                          ctx.target,
                          column.name,
                          castText(columnCode(column), numericFix),
                          true,
                          numericFix.note,
                       ),
                    ]
                  : [],
            });
         } else if (t.kind === "scalar" && t.text !== undefined) {
            const listed = exact.has(column.name);
            strings.push({
               path: leaf.path,
               comparison: t.text,
               acknowledged: listed,
            });
            const c = t.text;
            if (c.kind === "unsupported") {
               // No declaration acknowledges it, so no edit fixes it.
               refused = true;
               findings.push({
                  code: "extract-collation-unsupported",
                  severity: "error",
                  location: at(leaf.path),
                  message: `${where}${leaf.path} compares punctuation-insensitively on ${ctx.connectionName} (${c.collation}), so 'a-b' = 'ab' may hold there; no compare= value declares that yet`,
                  why: 'an extract states how each column compares, and compare="exact" acknowledges only case, accent and padding: a punctuation-insensitive filter, grouping, join or access gate would answer differently, unacknowledged',
                  fix: [],
               });
            } else if (
               (c.kind === "equality" || c.kind === "unknown") &&
               !listed
            ) {
               refused = true;
               findings.push({
                  code: "extract-collation-unacknowledged",
                  severity: "error",
                  location: at(leaf.path),
                  message:
                     t.textCast && !top
                        ? `${where}${leaf.path} ${c.kind === "equality" ? c.reason : "compares differently"} on ${ctx.connectionName}, so 'AB' = 'AB  ' holds there; the stored copy compares exactly, where 'AB' != 'AB  '. No edit can cast a member inside a list or record: cast its values to text in the origin's SQL, or leave ${column.name} out of the query`
                        : t.textCast
                          ? `${where}${leaf.path} ${c.kind === "equality" ? c.reason : "compares differently"} on ${ctx.connectionName}, so 'AB' = 'AB  ' holds there; the stored copy compares exactly, where 'AB' != 'AB  '. Cast ${column.name} to text and declare #(column) compare="exact" on it, the one fix offered, to accept that`
                          : c.kind === "equality"
                            ? `${where}${leaf.path} ${c.reason} on ${ctx.connectionName}, so 'Acme' = 'ACME' may hold there; the stored copy compares exactly, where 'Acme' != 'ACME'. Declare #(column) compare="exact" on ${column.name} to accept that`
                            : `could not determine how ${where}${leaf.path} compares on ${ctx.connectionName} (${c.reason}); declare #(column) compare="exact" on ${column.name} if it may compare exactly`,
                  why:
                     c.kind === "equality"
                        ? "a filter, a grouping, a join or an access gate over this column can answer differently once extracted; a deny-list gate fails open"
                        : "if it compares differently at the origin, a filter, a grouping, a join or an access gate over it can answer differently once extracted",
                  // A type that compares differently (`character(n)`) takes
                  // its cast and `compare="exact"` together, as one fix:
                  // `exact` alone would stop padded values matching. Under a
                  // list or record no edit can cast it, so it takes none.
                  fix: t.textCast
                     ? top
                        ? [
                             castAndCompareFix(
                                ctx.target,
                                column.name,
                                castText(columnCode(column), t.textCast),
                                t.textCast.note,
                             ),
                          ]
                        : []
                     : [compareExactFix(ctx.target, column.name, t.exactNote)],
               });
            } else if (c.kind === "order" && !listed) {
               notices.push({
                  code: "extract-collation-order",
                  message: `${where}${leaf.path} orders by ${c.collation} on ${ctx.connectionName}; its stored copy compares exactly, in codepoint order`,
                  why: "equality is unchanged; order_by, min, max and range filters over it can differ",
                  ...targetFields(ctx.target),
                  path: leaf.path,
               });
            }
         }
      }
      const duckdbType = refused ? undefined : duckdbTypeOf(column.type);
      out.push({
         name: column.name,
         originType: column.type.origin,
         ...(duckdbType !== undefined ? { duckdbType } : {}),
         strings,
      });
   }
   return { columns: out, findings, notices };
}
