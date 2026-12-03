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
 * or that the describe could not read, is refused until its path is in
 * `bytewise=`; a leaf whose equality is unchanged but whose sort order
 * differs gets a notice (`ExtractNotice`), never a finding.
 */

import {
   bytewiseFix,
   castFix,
   type ExtractFinding,
   type ExtractNotice,
   type ExtractFix,
} from "./extract_findings";

/** How a text leaf compares at the origin, as a byte-wise copy changes it. */
export type TextComparison =
   /** Byte for byte, as DuckDB compares: nothing changes. */
   | { readonly kind: "bytewise" }
   /** Equality unchanged, sort order differs: `collation` orders it at the origin. */
   | { readonly kind: "order"; readonly collation: string }
   /**
    * Equality changes: `reason` says how (a collation, a type), and `axes`,
    * when the describe can name them, which of the origin's rules a byte-wise
    * copy does not keep, for a warning that names what `exact` changes.
    */
   | {
        readonly kind: "equality";
        readonly reason: string;
        readonly axes?: readonly TextAxis[];
     }
   /** Not determined: `reason` says why. */
   | { readonly kind: "unknown"; readonly reason: string }
   /**
    * Equality changes in a way nothing the extract declares acknowledges
    * (Snowflake's punctuation-insensitive `-pi`, which no `compare=` value
    * names): refused whatever `bytewise=` lists.
    */
   | { readonly kind: "unsupported"; readonly reason: string };

/** One rule of an origin's text equality that a byte-wise copy does not keep. */
export type TextAxis = "case" | "accent" | "trailing spaces" | "leading spaces";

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
         * as text): offered before `bytewise=`.
         */
        readonly textCast?: OriginCast;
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
         * {@link UNCONSTRAINED_NUMERIC_CAST} (a wide sum keeps its scale).
         */
        readonly fix?: OriginCast;
     }
   | {
        readonly kind: "list";
        readonly origin: string;
        readonly element: OriginType;
     }
   | {
        readonly kind: "struct";
        readonly origin: string;
        readonly fields: readonly {
           readonly name: string;
           readonly type: OriginType;
        }[];
     };

/** How one text leaf of a column compares, and whether `bytewise=` lists it. */
export interface ExtractStringPath {
   /** `name`, `rec.field`, `tags[]`. */
   readonly path: string;
   readonly comparison: TextComparison;
   /** Whether `bytewise=` lists the path. */
   readonly acknowledged: boolean;
}

/** One output column of an extract, described. */
export interface ExtractColumn {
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
   readonly columns: readonly ExtractColumn[];
   readonly findings: readonly ExtractFinding[];
   /** What refuses nothing: each a `warn` package warning at load, never a finding. */
   readonly notices: readonly ExtractNotice[];
}

/** Where the extract is declared, and what it acknowledges. */
export interface ExtractContext {
   /** The origin connection's name, for messages. */
   readonly connectionName: string;
   readonly file?: string;
   readonly query?: string;
   /** The paths listed in `bytewise=`. */
   readonly bytewise: readonly string[];
}

/** One described column, before judging: its name, type and Malloy text. */
export interface DescribedColumn {
   readonly name: string;
   readonly type: OriginType;
   /** The Malloy text the column was written as, for a cast fix. */
   readonly code?: string;
}

/** A DuckDB identifier, quoted unless it is a plain lower-case name. */
function duckdbName(name: string): string {
   return /^[a-z_][a-z0-9_]*$/.test(name)
      ? name
      : `"${name.replace(/"/g, '""')}"`;
}

/** The DuckDB type of `t`, or undefined when any part of it is unmapped. */
export function duckdbTypeOf(t: OriginType): string | undefined {
   switch (t.kind) {
      case "scalar":
         return t.duckdb;
      case "list": {
         const element = duckdbTypeOf(t.element);
         return element === undefined ? undefined : `${element}[]`;
      }
      case "struct": {
         const members: string[] = [];
         for (const f of t.fields) {
            const m = duckdbTypeOf(f.type);
            if (m === undefined) return undefined;
            members.push(`${duckdbName(f.name)} ${m}`);
         }
         return `STRUCT(${members.join(", ")})`;
      }
      default:
         return undefined;
   }
}

/** The Malloy text of `column` with `cast` applied. */
function castExpression(column: DescribedColumn, cast: OriginCast): string {
   return castText(column.code ?? column.name, cast);
}

/** Malloy text `code` with `cast` applied: its template, or its suffix cast. */
function castText(code: string, cast: OriginCast): string {
   if (cast.template !== undefined) return cast.template.replace("{}", code);
   const simple = /^[A-Za-z_][\w.]*(\([^()]*\))?$/.test(code);
   return `${simple ? code : `(${code})`}${cast.cast}`;
}

/** The fixed scale a numeric fix casts to when nothing fixes one. */
export const UNCONSTRAINED_NUMERIC_CAST = '::"numeric(38,9)"';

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
   query: string | undefined,
   column: string,
   path: string,
   fix: OriginCast,
): ExtractFix | undefined {
   if (path.includes("[]")) return undefined;
   const own = path.replace(/\./g, "_");
   return castFix(
      query,
      own,
      castText(path, fix),
      true,
      `adds the member as its own column, ${own}; it does not remove ${column}, which still refuses the extract until it is taken out of the query${fix.note ? `; ${fix.note}` : ""}`,
   );
}

/**
 * The findings and description of `columns`, under `ctx`: an unmapped or
 * unconstrained leaf refuses its column (a cast fix when the leaf is the
 * column itself); a text leaf that compares differently for equality, or
 * unknown, refuses it until `bytewise=` lists its path; a text leaf with a
 * different sort order gets a notice, never a finding.
 */
export function judgeExtractColumns(
   columns: readonly DescribedColumn[],
   ctx: ExtractContext,
): ExtractDescription {
   const acknowledged = new Set(ctx.bytewise);
   const findings: ExtractFinding[] = [];
   const notices: ExtractNotice[] = [];
   const out: ExtractColumn[] = [];
   const at = (column: string) => ({
      ...(ctx.file !== undefined ? { file: ctx.file } : {}),
      ...(ctx.query !== undefined ? { query: ctx.query } : {}),
      column,
   });
   const where = ctx.query !== undefined ? `${ctx.query}.` : "";
   for (const column of columns) {
      let refused = false;
      const strings: ExtractStringPath[] = [];
      for (const leaf of leavesOf(column.type, column.name)) {
         const t = leaf.type;
         const top = leaf.path === column.name;
         if (t.kind === "unmapped") {
            refused = true;
            const member =
               t.fix && !top
                  ? memberFix(ctx.query, column.name, leaf.path, t.fix)
                  : undefined;
            const fix: ExtractFix[] = !t.fix
               ? []
               : top
                 ? [
                      castFix(
                         ctx.query,
                         column.name,
                         castExpression(column, t.fix),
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
            findings.push({
               code: "extract-numeric-unconstrained",
               severity: "error",
               location: at(leaf.path),
               message: `${where}${leaf.path} is ${t.reason} on ${ctx.connectionName}; no DECIMAL of a fixed scale is sure to hold it`,
               why: "an extract stores a numeric as a DECIMAL of fixed precision and scale, which the origin does not give this column",
               fix: top
                  ? [
                       castFix(
                          ctx.query,
                          column.name,
                          castExpression(
                             column,
                             t.fix ?? {
                                cast: UNCONSTRAINED_NUMERIC_CAST,
                                changesValues: true,
                             },
                          ),
                          true,
                          t.fix?.note ??
                             "rounds to 9 decimal places at the origin; pick the scale the values need",
                       ),
                    ]
                  : [],
            });
         } else if (t.kind === "scalar" && t.text !== undefined) {
            const listed = acknowledged.has(leaf.path);
            strings.push({
               path: leaf.path,
               comparison: t.text,
               acknowledged: listed,
            });
            const c = t.text;
            if (c.kind === "unsupported") {
               // No declaration acknowledges it, so there is no edit to
               // offer: the advice is in the message, and the fix is empty.
               refused = true;
               findings.push({
                  code: "extract-collation-unacknowledged",
                  severity: "error",
                  location: at(leaf.path),
                  message: `${where}${leaf.path} ${c.reason} on ${ctx.connectionName}: no compare= value acknowledges that, so give the column another collation at the origin, or leave it out of the query`,
                  why: "a filter, a grouping, a join or an access gate over this column can answer differently once extracted, in a way an extract cannot declare",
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
                     c.kind === "equality"
                        ? `${where}${leaf.path} ${c.reason} on ${ctx.connectionName}, so 'Acme' = 'ACME' may hold there; extracted, it compares bytes, and 'Acme' != 'ACME'`
                        : `could not determine how ${where}${leaf.path} compares on ${ctx.connectionName} (${c.reason}); confirm it is safe to compare exactly`,
                  why:
                     c.kind === "equality"
                        ? "a filter, a grouping, a join or an access gate over this column can answer differently once extracted; a deny-list gate fails open"
                        : "if it compares differently at the origin, a filter, a grouping, a join or an access gate over it can answer differently once extracted",
                  fix: [
                     ...(top && t.textCast
                        ? [
                             castFix(
                                ctx.query,
                                column.name,
                                castExpression(column, t.textCast),
                                t.textCast.changesValues,
                                t.textCast.note,
                             ),
                          ]
                        : []),
                     bytewiseFix(ctx.query, leaf.path),
                  ],
               });
            } else if (c.kind === "order") {
               notices.push({
                  code: "extract-collation-order",
                  message: `${where}${leaf.path} orders by ${c.collation} on ${ctx.connectionName}, by bytes extracted`,
                  ...(ctx.query !== undefined ? { query: ctx.query } : {}),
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

/**
 * The text paths of `columns` that a rewritten `storage=` declaration gives
 * `compare="exact"` (settled 3 and Q-O): every leaf whose equality changes
 * once extracted, on any axis, and every leaf whose comparison could not be
 * read. A leaf no declaration acknowledges (`unsupported`, Snowflake's
 * `-pi`) is left out, so it still refuses. A hand-written extract infers
 * none of these.
 */
export function pathsToInferExact(
   columns: readonly DescribedColumn[],
): string[] {
   const out: string[] = [];
   for (const column of columns) {
      for (const leaf of leavesOf(column.type, column.name)) {
         const c = leaf.type.kind === "scalar" ? leaf.type.text : undefined;
         if (c?.kind === "equality" || c?.kind === "unknown") {
            out.push(leaf.path);
         }
      }
   }
   return out;
}
