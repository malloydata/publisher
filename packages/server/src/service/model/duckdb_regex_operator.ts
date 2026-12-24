// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package warning `duckdb-regex-partial-match`: hand-written DuckDB SQL
 * uses `~` or `!~`. DuckDB 1.5 matched the whole text with them and DuckDB 2
 * matches any part of it, so a filter can return more rows with no error.
 * Nothing is refused and no SQL is rewritten.
 *
 * Only these two changed without an error, checked on DuckDB 1.5.5 and 2.0.1
 * (duckdb_regex_operator.spec.ts pins 2.0.1's side):
 * - `~*` and `!~*` did not exist in 1.5.5, so no SQL can rely on an old
 *   meaning; `OPERATOR(~)` is an error in 2.0.1.
 * - `SIMILAR TO`, `~~`, `!~~`, `~~*`, `!~~*`, `~~~` and the prefix `~`
 *   (bitwise not) mean what they meant.
 *
 * Which SQL DuckDB runs is the model's author SQL inventory
 * (author_sql_inventory.ts), which holds DuckDB-dialect text only and which
 * the load worker has already read. A model whose inventory holds no `~`
 * costs a substring search. For the others the file's own string literals are
 * read, for the position, and for what the author wrote: the SQL Malloy
 * writes for a `%{ … }` is not hand-written.
 */

import {
   lexAll,
   stripMalloyCommentsAndLiterals,
   type Token,
} from "../core/malloy_lexer_core";
import {
   duckDBRegexMatches,
   type DuckDBRegexMatch,
} from "../duckdb/duckdb_regex_match";
import type { AuthorSqlInventory } from "./author_sql_inventory";

/** `PackageWarning.code` of a use of DuckDB's `~` or `!~`. */
const DUCKDB_REGEX_PARTIAL_MATCH = "duckdb-regex-partial-match";

/** The most uses listed for one package; one more warning counts the rest. */
export const DUCKDB_REGEX_USES_LISTED = 20;

type Operator = DuckDBRegexMatch["operator"];

/** One use, where the model file writes it; line and column count from 1. */
interface PlacedUse {
   operator: Operator;
   line: number;
   column: number;
}

/** `.sql()`, or a `sql_*` function. */
type SqlForm = "source" | "expression";

/** What one model says of the operators. */
export interface DuckDBRegexUses {
   placed: PlacedUse[];
   /** Each literal of this file that uses one. */
   literals: { from: SqlForm; pieces: string[] }[];
   /** The compiled SQL that uses one, whichever file wrote it. */
   compiled: { from: SqlForm; text: string; operators: Operator[] }[];
}

const NONE: DuckDBRegexUses = { placed: [], literals: [], compiled: [] };

/** Malloy's functions that take SQL as text. */
const SQL_FUNCTION = /^sql_(number|string|date|timestamp|boolean)$/i;
/** An interpolated field in such a function's text. */
const FIELD = /\$\{[^}]*\}/g;
/** How deep `%{ … }` blocks are read inside each other; a use further in has no position of its own. */
const NESTED_BLOCKS_READ = 16;
/** What stands between the fragments of a raw SQL expression in its key. */
const FIELD_MARK = "\0";

/**
 * The uses of `~` and `!~` in one model: in its IR's `inventory`, and in its
 * own file's `source` when that is known.
 */
export function duckDBRegexUses(
   inventory: AuthorSqlInventory,
   source: string | undefined,
): DuckDBRegexUses {
   const compiled: DuckDBRegexUses["compiled"] = [];
   const add = (from: SqlForm, sql: string, text: string) => {
      const operators = [
         ...new Set(duckDBRegexMatches(sql).map((m) => m.operator)),
      ];
      if (operators.length > 0) compiled.push({ from, text, operators });
   };
   for (const sql of inventory.sqlSources) {
      if (sql.includes("~")) add("source", sql, oneSpace(sql));
   }
   for (const { fragments } of inventory.expressions) {
      if (fragments.some((f) => f.includes("~"))) {
         add("expression", fragments.join(" NULL "), expressionKey(fragments));
      }
   }
   if (compiled.length === 0) return NONE;
   const placed: PlacedUse[] = [];
   const literals: DuckDBRegexUses["literals"] = [];
   if (source !== undefined) {
      const lineStarts = lineStartsOf(source);
      for (const literal of duckDBLiterals(source, 0, inventory)) {
         const uses = duckDBRegexMatches(literal.sql);
         if (uses.length === 0) continue;
         literals.push({ from: literal.from, pieces: literal.pieces });
         for (const use of uses) {
            placed.push({
               operator: use.operator,
               ...positionAt(lineStarts, literal.offsets[use.start]),
            });
         }
      }
      placed.sort((a, b) => a.line - b.line || a.column - b.column);
   }
   return { placed, literals, compiled };
}

/** One literal of DuckDB SQL. */
interface Literal {
   from: SqlForm;
   sql: string;
   /** The offset in the file of each character of `sql`. */
   offsets: number[];
   /** The author's text between its interpolations, as {@link oneSpace} reads it. */
   pieces: string[];
}

/**
 * The SQL literals in `text` that DuckDB runs and that hold a `~`: the
 * argument of `.sql()` on a connection of `inventory`, and of a `sql_*`
 * function whose text the inventory holds (the same text written on another
 * database in the same file cannot be told apart, and counts). `base` is
 * where `text` starts in the file. None when the text does not lex.
 */
function duckDBLiterals(
   text: string,
   base: number,
   inventory: AuthorSqlInventory,
): Literal[] {
   const connections = new Set(inventory.byConnection.map((s) => s.connection));
   const expressions = new Set(
      inventory.expressions.map((e) => expressionKey(e.fragments)),
   );
   const found: Literal[] = [];
   const read = (part: string, from: number, depth: number) => {
      const tokens = lexAll(part) ?? [];
      for (let k = 0; k < tokens.length; k++) {
         const token = tokens[k];
         if (!/^['"]/.test(token.text) || !token.text.includes("~")) continue;
         const block = token.text.startsWith('"""');
         const malloy = block ? interpolationsOf(token.text) : [];
         for (const { start, end } of malloy) {
            // Each level reads its inner text again.
            if (depth < NESTED_BLOCKS_READ) {
               read(
                  token.text.slice(start, end),
                  from + token.start + start,
                  depth + 1,
               );
            }
         }
         const callee = tokens[k - 2];
         if (tokens[k - 1]?.text !== "(" || !callee) continue;
         const literal = block
            ? blockLiteral(token, malloy, from)
            : quotedLiteral(token, from);
         if (callee.text === "sql" && tokens[k - 3]?.text === ".") {
            const name = tokens[k - 4];
            if (name && connections.has(nameOf(name))) found.push(literal);
         } else if (SQL_FUNCTION.test(callee.text)) {
            const { fragments, sql } = withoutFields(literal.sql);
            const key = expressionKey(fragments);
            if (!expressions.has(key)) continue;
            found.push({
               ...literal,
               from: "expression",
               sql,
               pieces: [key],
            });
         }
      }
   };
   read(text, base, 0);
   return found;
}

/**
 * A `sql_*` text's fragments around its fields, and the text with each field
 * as one word. {@link FIELD} runs only up to the last `}`: past it, each
 * unclosed `${` would be scanned to the end, quadratic in the text.
 */
function withoutFields(text: string): { fragments: string[]; sql: string } {
   const end = text.lastIndexOf("}") + 1;
   const closed = text.slice(0, end);
   const rest = text.slice(end);
   const fragments = closed.split(FIELD);
   fragments.push(fragments.pop() + rest);
   return {
      fragments,
      sql: closed.replace(FIELD, (field) => word(field.length)) + rest,
   };
}

/** One SQL word of `length` characters, in the place of an interpolation. */
function word(length: number): string {
   return "x".repeat(length);
}

/** The Malloy inside each `%{ … }` of a `"""` block, by its offsets in the token. */
function interpolationsOf(block: string): { start: number; end: number }[] {
   if (!block.includes("%{")) return [];
   // The SQL is blank here, and the Malloy is as written.
   const code = stripMalloyCommentsAndLiterals(block);
   const found: { start: number; end: number }[] = [];
   for (let at = code.indexOf("%{"); at >= 0; at = code.indexOf("%{", at)) {
      const start = at + 2;
      let depth = 1;
      for (at = start; at < code.length && depth > 0; at++) {
         if (code[at] === "{") depth++;
         else if (code[at] === "}") depth--;
      }
      found.push({ start, end: at - 1 });
   }
   return found;
}

/** A `"""` block: its text is verbatim. */
function blockLiteral(
   token: Token,
   malloy: readonly { start: number; end: number }[],
   base: number,
): Literal {
   const pieces: string[] = [];
   let sql = "";
   let from = 3;
   for (const { start, end } of malloy) {
      const piece = token.text.slice(from, start - 2);
      pieces.push(oneSpace(piece));
      sql += piece + word(end + 1 - (start - 2));
      from = end + 1;
   }
   const last = token.text.slice(from, -3);
   pieces.push(oneSpace(last));
   sql += last;
   const first = base + token.start + 3;
   return {
      from: "source",
      sql,
      offsets: Array.from({ length: sql.length }, (_, i) => first + i),
      pieces,
   };
}

/** What a Malloy string's one-letter escapes stand for; any other letter stands for itself. */
const ESCAPES: Readonly<Record<string, string>> = {
   b: "\b",
   f: "\f",
   n: "\n",
   r: "\r",
   t: "\t",
};
/** A character escaped by its code, at the start of the text. */
const CODE_ESCAPE = /^\\[u]([0-9a-fA-F]{4})/;

/** A `'…'`, `"…"` or backticked token, decoded as Malloy decodes it. */
function quotedLiteral(token: Token, base: number): Literal {
   const text = token.text;
   let sql = "";
   const offsets: number[] = [];
   for (let i = 1; i < text.length - 1; ) {
      offsets.push(base + token.start + i);
      if (text[i] !== "\\") {
         sql += text[i++];
         continue;
      }
      const code = CODE_ESCAPE.exec(text.slice(i, i + 6));
      sql += code
         ? String.fromCharCode(parseInt(code[1], 16))
         : (ESCAPES[text[i + 1]] ?? text[i + 1]);
      i += code ? 6 : 2;
   }
   return { from: "source", sql, offsets, pieces: [oneSpace(sql)] };
}

function nameOf(token: Token): string {
   return token.text.startsWith("`") ? quotedLiteral(token, 0).sql : token.text;
}

/** `text` with each run of whitespace as one space, since Malloy may take the indent off a block. */
function oneSpace(text: string): string {
   return text.replace(/\s+/g, " ").trim();
}

/** A raw SQL expression, by the text around its fields. */
function expressionKey(fragments: readonly string[]): string {
   return fragments
      .map(oneSpace)
      .filter((fragment) => fragment !== "")
      .join(FIELD_MARK);
}

function lineStartsOf(text: string): number[] {
   const starts = [0];
   for (let at = text.indexOf("\n"); at >= 0; at = text.indexOf("\n", at + 1)) {
      starts.push(at + 1);
   }
   return starts;
}

function positionAt(
   lineStarts: readonly number[],
   offset: number,
): { line: number; column: number } {
   // The last line that starts at or before the offset.
   let line = 1;
   for (let end = lineStarts.length; line < end; ) {
      const middle = Math.ceil((line + end) / 2);
      if (lineStarts[middle - 1] > offset) end = middle - 1;
      else line = middle;
   }
   return { line, column: offset - lineStarts[line - 1] + 1 };
}

/** Whether `text` starts with the first of `pieces` and holds the others after it, in order. */
function startsInOrder(text: string, pieces: readonly string[]): boolean {
   if (!text.startsWith(pieces[0])) return false;
   let end = 0;
   for (const piece of pieces) {
      // From the last piece on, so a text of many pieces is read once.
      const at = text.indexOf(piece, end);
      if (at < 0) return false;
      end = at + piece.length;
   }
   return true;
}

/** What the warning says of `operator`. */
function adviceFor(operator: Operator): string {
   const not = operator === "!~" ? "NOT " : "";
   return (
      `hand-written DuckDB SQL uses \`${operator}\`. In DuckDB 2 it matches any part of the text, ` +
      `where DuckDB 1.5 matched the whole text. For the old meaning use ` +
      `\`${not}regexp_full_match(text, pattern)\`; to keep a partial match and silence ` +
      `this warning use \`${not}regexp_matches(text, pattern)\``
   );
}

/**
 * The package's warnings, one for each use, on the file that writes it. SQL
 * that no file's text accounts for (a notebook cell's, say) is reported once,
 * with no position, on the first model that compiles it.
 */
export function duckDBRegexWarnings(
   models: Iterable<readonly [modelPath: string, uses: DuckDBRegexUses]>,
): { model: string; code: string; severity: "warn"; message: string }[] {
   const using = [...models].filter(([, uses]) => uses.compiled.length > 0);
   if (using.length === 0) return [];
   const found = using.flatMap(([model, { placed }]) =>
      placed.map((use) => ({
         model,
         message: `line ${use.line}, column ${use.column}: ${adviceFor(use.operator)}`,
      })),
   );
   const whole = new Set<string>();
   /** The `.sql()` blocks with embedded Malloy, known only by their pieces. */
   const inPieces: string[][] = [];
   for (const { from, pieces } of using.flatMap(([, uses]) => uses.literals)) {
      if (pieces.length === 1) whole.add(`${from} ${pieces[0]}`);
      else inPieces.push(pieces);
   }
   const reported = new Set<string>();
   for (const [model, { compiled }] of using) {
      for (const { from, text, operators } of compiled) {
         const key = `${from} ${text}`;
         if (reported.has(key)) continue;
         reported.add(key);
         const written =
            whole.has(key) ||
            (from === "source" &&
               inPieces.some((pieces) => startsInOrder(text, pieces)));
         if (written) continue;
         for (const operator of operators) {
            found.push({ model, message: adviceFor(operator) });
         }
      }
   }
   const listed = found.slice(0, DUCKDB_REGEX_USES_LISTED);
   const rest = found.slice(DUCKDB_REGEX_USES_LISTED);
   if (rest.length > 0) {
      const files = [...new Set(rest.map((use) => use.model))];
      const more = files.length - 5;
      listed.push({
         model: rest[0].model,
         message:
            `${rest.length} more uses of \`~\` or \`!~\` in hand-written DuckDB SQL are not listed, in ` +
            `${files.slice(0, 5).join(", ")}${more > 0 ? ` and ${more} more files` : ""}`,
      });
   }
   return listed.map((use) => ({
      ...use,
      code: DUCKDB_REGEX_PARTIAL_MATCH,
      severity: "warn" as const,
   }));
}
