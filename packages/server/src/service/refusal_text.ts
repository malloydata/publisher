// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The text edits source-level refusal makes (docs/schema-drift.md, section
 * 5): a model file's top-level statements read from its text, and the only
 * edits that refusal ever makes to it. Each edit only removes: a whole
 * `source:`, `query:` or `run:` statement with the annotations above it, or
 * one name of a selective import or an export list. Every removed character
 * becomes a space and every line break stays, so each later position in the
 * file is where it was and a compiler error still points into the file as
 * written. Never a field, a `where:`, an access modifier, an include list, a
 * model-level `##` annotation, or an annotation of a statement that stays.
 */
import {
   lexAll,
   statementAnnotationsFrom,
   type Token,
} from "./malloy_lexer_core";

/** A 0-based position, as Malloy and LSP write one. */
export interface TextPosition {
   line: number;
   character: number;
}

/** One name of a selective import or an export list, as written. */
export interface ListItem {
   name: string;
   /** Offsets of the name's token. */
   start: number;
   end: number;
}

/** One top-level statement of a model file. */
export interface TopLevelStatement {
   /** `source`, `query`, `run`, `given`, `import`, `export`, … in lower case. */
   keyword: string;
   /** The names it declares: each item of a `source:` or `query:`. */
   names: string[];
   /** Where its annotations start (its keyword when it has none). */
   from: number;
   /** Its keyword. */
   head: number;
   /** Just past its last token. */
   end: number;
   /** The names of a selective import (`import { a, b } from …`) or an export list. */
   items?: ListItem[];
   /** A selective import's file, as written between its quotes. */
   importPath?: string;
}

/** The statements refusal may remove whole. */
export const REMOVABLE_KEYWORDS: ReadonlySet<string> = new Set([
   "source",
   "query",
   "run",
]);

/**
 * The top-level statements of `text`, in order, or undefined when it does
 * not lex (brackets that do not balance, a string that does not close): a
 * file refusal cannot read is refused whole.
 */
export function topLevelStatements(
   text: string,
): TopLevelStatement[] | undefined {
   const tokens = lexAll(text);
   if (!tokens) return undefined;
   const heads: number[] = [];
   for (let k = 0; k < tokens.length; k++) {
      const t = tokens[k];
      if (t.depth !== 0 || t.kind !== "word") continue;
      const colon = tokens[k + 1]?.text === ":" && tokens[k + 2]?.text !== ":";
      if (colon || t.text === "import" || t.text === "export") heads.push(k);
   }
   const statements: TopLevelStatement[] = [];
   for (let h = 0; h < heads.length; h++) {
      const k = heads[h];
      const last = (heads[h + 1] ?? tokens.length) - 1;
      const head = tokens[k];
      const floor = k > 0 ? tokens[k - 1].end : 0;
      const statement: TopLevelStatement = {
         keyword: head.text,
         names: [],
         from: statementAnnotationsFrom(text, floor, head.start),
         head: head.start,
         end: tokens[last].end,
      };
      const body = tokens.slice(k + 1, last + 1);
      if (statement.keyword === "source" || statement.keyword === "query") {
         statement.names = declaredNames(body.slice(1));
      } else if (
         statement.keyword === "import" ||
         statement.keyword === "export"
      ) {
         const list = braceList(body);
         if (list) statement.items = list;
         if (statement.keyword === "import") {
            const quoted = body.find(
               (_t, i) => i > 0 && body[i - 1].text === "from",
            );
            if (quoted && /^["']/.test(quoted.text)) {
               statement.importPath = quoted.text.slice(1, -1);
            }
         }
      }
      statements.push(statement);
   }
   return statements;
}

/** The first token of each depth-0 item of a `source:` or `query:` statement. */
function declaredNames(items: readonly Token[]): string[] {
   const names: string[] = [];
   let atItemStart = true;
   for (const t of items) {
      if (t.depth === 0 && t.text === ",") {
         atItemStart = true;
         continue;
      }
      if (atItemStart && t.depth === 0) {
         if (t.kind === "word") names.push(t.text);
         else if (t.text.length > 1 && t.text.startsWith("`")) {
            names.push(t.text.slice(1, -1));
         }
      }
      atItemStart = false;
   }
   return names;
}

/** The names inside the `{ … }` that opens `body`, or undefined when it has none. */
function braceList(body: readonly Token[]): ListItem[] | undefined {
   if (body[0]?.text !== "{") return undefined;
   const items: ListItem[] = [];
   for (const t of body.slice(1)) {
      if (t.text === "}" && t.depth === 0) return items;
      if (t.depth !== 1) continue;
      if (t.kind === "word") {
         items.push({ name: t.text, start: t.start, end: t.end });
      } else if (t.text.length > 1 && t.text.startsWith("`")) {
         items.push({ name: t.text.slice(1, -1), start: t.start, end: t.end });
      }
   }
   return undefined;
}

/** The offset of `at` in `text`, or -1 past its end. */
export function offsetAt(text: string, at: TextPosition): number {
   let offset = 0;
   for (let line = 0; line < at.line; line++) {
      const next = text.indexOf("\n", offset);
      if (next < 0) return -1;
      offset = next + 1;
   }
   const target = offset + at.character;
   return target <= text.length ? target : -1;
}

/** The position of `offset` in `text`. */
export function positionAt(text: string, offset: number): TextPosition {
   let line = 0;
   let lineStart = 0;
   for (let i = text.indexOf("\n"); i >= 0 && i < offset; ) {
      line++;
      lineStart = i + 1;
      i = text.indexOf("\n", lineStart);
   }
   return { line, character: offset - lineStart };
}

/**
 * The statement whose span holds `offset`: from where its annotations start
 * up to where the next statement's do. Undefined for a position before the
 * first statement (a `##` annotation, a `##!` flag).
 */
export function statementAt(
   statements: readonly TopLevelStatement[],
   offset: number,
): TopLevelStatement | undefined {
   for (let i = statements.length - 1; i >= 0; i--) {
      if (offset >= statements[i].from) {
         const next = statements[i + 1];
         return next === undefined || offset < next.from
            ? statements[i]
            : undefined;
      }
   }
   return undefined;
}

/** `text` with `[from, to)` blanked: each character a space, each line break kept. */
export function blankRange(text: string, from: number, to: number): string {
   return (
      text.slice(0, from) +
      text.slice(from, to).replace(/[^\r\n]/g, " ") +
      text.slice(to)
   );
}

/** `text` with `statement` and the annotations above it blanked. */
export function removeStatement(
   text: string,
   statement: TopLevelStatement,
): string {
   return blankRange(text, statement.from, statement.end);
}

/**
 * `text` with the list item `item` of `statement` blanked along with one
 * comma beside it (the one after it, else the one before), so the list still
 * parses. Undefined when it is the list's only remaining name: the caller
 * removes a selective import whole, and refuses a file whose export list
 * would be left empty (an empty list does not parse, and removing an export
 * statement would export everything).
 */
export function removeListItem(
   text: string,
   statement: TopLevelStatement,
   item: ListItem,
): string | undefined {
   const items = (statement.items ?? []).filter((i) =>
      /\S/.test(text.slice(i.start, i.end)),
   );
   const index = items.findIndex((i) => i.start === item.start);
   if (index < 0 || items.length === 1) return undefined;
   const next = items[index + 1];
   if (next !== undefined) {
      const comma = text.indexOf(",", item.end);
      return blankRange(text, item.start, comma >= 0 ? comma + 1 : item.end);
   }
   const prev = items[index - 1];
   const comma = text.lastIndexOf(",", item.start);
   return blankRange(text, comma > prev.end ? comma : item.start, item.end);
}

/**
 * How `statement` reaches `name`: through a join (a `join_one:`,
 * `join_many:` or `join_cross:` item names it), as the base of a `->` query,
 * or (otherwise) as an `extend` base or a reference in its body. `gate` when
 * the name appears only in the statement's annotations.
 */
export function reachedVia(
   text: string,
   statement: TopLevelStatement,
   name: string,
): "join" | "query" | "extend" | "gate" {
   const body = lexAll(text.slice(statement.head, statement.end));
   if (!body) return "extend";
   const at = body.findIndex((t) => t.kind === "word" && t.text === name);
   if (at < 0) {
      const notes = text.slice(statement.from, statement.head);
      return new RegExp(`\\b${escapeRegExp(name)}\\b`).test(notes)
         ? "gate"
         : "extend";
   }
   for (let k = at - 1; k >= 0; k--) {
      const t = body[k];
      if (t.depth > body[at].depth) continue;
      if (t.kind === "word" && body[k + 1]?.text === ":") {
         if (t.text.startsWith("join_")) return "join";
         break;
      }
   }
   const after = body[at + 1];
   const arrow = after?.text === "-" && body[at + 2]?.text === ">";
   return arrow ? "query" : "extend";
}

function escapeRegExp(text: string): string {
   return text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/** Whether `statement`'s text, annotations included, names `name` as a word. */
export function statementNames(
   text: string,
   statement: TopLevelStatement,
   name: string,
): boolean {
   const tokens = lexAll(text.slice(statement.head, statement.end));
   if (tokens?.some((t) => t.kind === "word" && t.text === name)) return true;
   return reachedVia(text, statement, name) === "gate";
}
