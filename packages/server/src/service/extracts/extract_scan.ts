// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The extract pre-pass: every `#(extract) into="<connection>.<name>"` a
 * package declares, read before the package compiles.
 *
 * An extract's readers (`credible.table('orders')`) are bound at load to the
 * package's physical table (extract_binding.ts), so the targets must be known
 * before the compile asks for their schemas. That compile cannot be the
 * source of truth: a reader of an unbound target would resolve to the
 * managed catalog's own `main.orders`. So the declarations are read from
 * Malloy's own parse (the translator's parse step, no schema and no
 * connection), never a text match:
 *
 * - every file of the package, and the import closure of each file that
 *   declares an extract (imports resolved as the translator resolves them);
 * - the notes Malloy attaches to each query-shaped target (a named query, a
 *   view in a source's own `extend`, a source written as a query): a block's
 *   notes, the definition's own, and those around its `is`, line notes and
 *   `#|…|#` block notes alike, each line of a multi-line declaration merged
 *   on the route as Malloy merges it (`Annotations.parseAsTag`);
 * - `#(column) compare=` on the extract query's output fields;
 * - each extract query's ancestors: the top-level definitions its text
 *   reaches by name, transitively, through the file's own statements and its
 *   imports (a selective import's rename included), whose text is part of
 *   what the extract reads, and the connections they read.
 *
 * A declaration that cannot be bound is a finding, and every finding fails
 * the load: `#(extract)` on a table-shaped source, a key the route does not
 * read, a malformed `into=`, `freshness.window=` or `freshness.max=` (the
 * window optional, resolved from the tag, the model file, then
 * `publisher.json`), two extracts into one target, and a view that refines
 * or nests a view target. A `#(column)` note that cannot be read fails the
 * load in the package's `#(column)` check (service/core/annotations/column_note.ts). A query
 * that reads a given or a gated source is marked caller-dependent, which
 * refuses that extract alone (extract_binding.ts).
 */

import { destinationTablePath } from "../materialization/domain/destination_table_path";
import { Annotations, MalloyTranslator } from "@malloydata/malloy";
import { ParseUtil, type Tag } from "@malloydata/malloy-tag";
import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { MalloySQLStatementType } from "@malloydata/malloy-sql";
import type { components } from "../../api";
import { MODEL_FILE_SUFFIX, NOTEBOOK_FILE_SUFFIX } from "../../constants";
import { storedTextKey } from "../address/stored_address";
import {
   ImportOutsidePackageError,
   listPackageTree,
   readPackageURL,
} from "../../utils";
import { createEventLoopYielder } from "../core/event_loop_yield";
import {
   declaresRoute,
   payloadOfNote,
   routeOfNote,
   sigilLineNames,
   routeGroup,
   unreadRouteKeys,
   writesPath,
   type AnnotationFinding,
} from "../core/annotations/annotation_reader";
import {
   COLUMN_COMPARE_VALUE,
   readColumnNote,
} from "../core/annotations/column_note";
import { lastQueryMetadataWrite } from "../core/annotations/old_key_forms";
import { QUERY_METADATA_INVALID_CODE } from "../materialization/domain/query_metadata_group";
import { parseMalloynb } from "../deprecated/malloynb";
import { CANONICAL_AUTHORIZE_ROUTES } from "../governance/authorize_routes";
import {
   DURATION_TOO_LONG_PROBLEM,
   durationTooLong,
   extractMaxBelowPackageWindowMessage,
   FRESHNESS_WINDOW_PROBLEM,
   freshnessWindowSeconds,
} from "../materialization/domain/freshness";
import {
   namesExtractAddress,
   type ExtractPackageWindowMax,
} from "../materialization/domain/extract_generation";
import { identifier, stringLiteral } from "../core/malloy_text";
import { overlayKey } from "../core/overlay_key";
import { savedTargetPath } from "../core/saved_target";
import type { QueryMetadata } from "../connections/query_metadata";
import { readQueryMetadataGroup } from "../materialization/domain/query_metadata_group";
import {
   type PackageManifestRead,
   readPackageManifest,
} from "../core/package_manifest";
import { nameTokenPattern, viewCallPattern } from "../core/view_call";
import { declares, readRoute } from "../materialization/plan/declaration";
import {
   MAY_DECLARE_STORAGE,
   retiredStorageFindings,
   extractSources,
   queryRootedExtracts,
   type SourceRoots,
   type StorageDefinition,
   type StorageFile,
   type StorageNote,
   type StorageRewriteContext,
   type StorageSourceFile,
} from "./storage_rewrite";
import { sha256Hex } from "../address/digest";
import { compileURL, diskFile, isCompileFile } from "../core/compile_root";

/** The route an extract is declared on: `#(extract)`. */
const EXTRACT_ROUTE = "extract";
/** The routes of every table that a run builds. */
const STORED_ROUTES = ["materialize", "rollup", EXTRACT_ROUTE];

/**
 * An `into=` part: a letter or underscore, then letters, digits and
 * underscores, as a `.table()` name and a SQL identifier read it bare (an
 * address lower-cases it).
 */
const PLAIN = /^[A-Za-z_][A-Za-z0-9_]*$/;

/** A definition a declaration reads, by name. */
interface ExtractAncestor {
   name: string;
   /** Package-relative path of the file that declares it. */
   modelPath: string;
   /** Its definition, canonical (see {@link ExtractDeclaration.queryText}). */
   text: string;
}

/** One `#(extract)` declaration, as the pre-pass reads it. */
export interface ExtractDeclaration {
   /** Package-relative path of the file that declares it. */
   modelPath: string;
   queryName: string;
   /** The connection `into=` names (a managed database's). */
   connection: string;
   /** The table name `into=` names on it, as written. */
   target: string;
   /** What it annotates: a named query, a view, or a query-shaped source. */
   targetKind: "query" | "view" | "source";
   /** The source a view or a query-shaped source target is. */
   sourceName?: string;
   /** A view target's name. */
   viewName?: string;
   /** The output columns declared `#(column) compare="exact"`. */
   exactCompare: string[];
   /** Its `#(extract)`'s `query_metadata`, which its origin reads carry. */
   queryMetadata?: QueryMetadata;
   /**
    * A hand-written source target built on a name whose compiled root its
    * origin's state kept the load from reading: copied from its text, and
    * refused until its origin answers, or held on a generation bound at its
    * address.
    */
   shapeUndecided?: { code: string; message: string };
   /**
    * Its query before a chain is put in: the text that reads each extract it
    * copies by name from that one's own query, as a live query does
    * (extract_live_check.ts). Absent when it copies none by name.
    */
   unchained?: { compileText: string; compileQuery?: string };
   /** The extracts whose copies it reads, each `<connection>.<target>`, lower case. */
   copies?: readonly string[];
   /** The names of what its text reads that also stand for another definition, with the files that declare or import each. */
   namedTwice?: readonly { name: string; modelPaths: readonly string[] }[];
   /**
    * Why it alone is refused, never built and never read, while the package
    * loads: its text does not match what a live query reads.
    */
   refusedAlone?: { code: string; message: string };
   /**
    * What a hand-written extract's describe at load found of its origin:
    * the first finding, once its binder described it, which the outcome
    * rule decides (extract_origin_state.ts).
    */
   originFinding?: { code: string; message: string; detail?: string };
   /** Every finding that describe found, {@link originFinding} first. */
   originFindings?: OriginFinding[];
   /**
    * Its freshness window, resolved most specific first: the tag's
    * `freshness.window=`, the model file's, then the package's. Absent when
    * no layer sets one.
    */
   freshnessWindow?: string;
   /** `freshness.max=`, from the tag only. */
   freshnessMax?: string;
   /**
    * A `freshness.max=` with no `freshness.window=` of its own: it is held
    * to the package default window, which a policy PATCH may change after
    * this scan (freshness_checks.ts, `extractMaxBelowPackageWindow`).
    * `subject` names the declaration as its finding does.
    */
   packageWindowMax?: ExtractPackageWindowMax;
   /**
    * Why it is refused as caller-dependent (`extract-caller-dependent`'s
    * message): its query, or something upstream of it, reads a given or
    * passes through a gated source.
    */
   callerDependent?: string;
   /**
    * `refresh="incremental"` with its `watermark=`, and optionally
    * `merge_key=` and `lookback=` (in seconds): each refresh commits a delta
    * as a generation of its own (docs/extracts.md, "Incremental extracts").
    */
   incrementalBuild?: {
      watermark: string;
      mergeKey?: string;
      lookback?: string;
   };
   /**
    * The query's definition (its name, `is`, and expression; no note), as
    * Malloy's lexer reads it: its tokens, comments and layout dropped, so an
    * edit to either is not an edit to the query.
    */
   queryText: string;
   /** The definitions its text reaches by name, transitively, sorted by name and file. */
   ancestors: ExtractAncestor[];
   /** Every connection the query and its ancestors name, sorted. */
   readsConnections: string[];
   /**
    * Every `.table()` the query and its ancestors read on a connection the
    * package does not extract into: the binding checks each names its table
    * in full for its connection's dialect.
    */
   tableReads?: { connection: string; path?: string }[];
   /**
    * The first read the query and its ancestors make on a connection the
    * package extracts into that is not a `.table()` of one of its extracts'
    * targets (another `.table()`, a `.sql()` or a `.virtual()`), as its
    * author wrote it: a DuckLake read outside a chain, which refuses the
    * extract.
    */
   unchainedRead?: { connection: string; shown: string };
   /**
    * A model that defines the query alone: the compiler flags of the files
    * it reads, its ancestors (each before what reads it), and the query.
    * Compiled before the package (the readers in its file need its table's
    * schema first), so it never reads a reader.
    */
   compileText: string;
   /**
    * The query statement {@link compileText} ends with, on a line of its own:
    * the text before it and its line break is the flags and definitions the
    * query reads, which extracts over one source share.
    */
   compileQuery?: string;
   /** The query {@link compileText} defines the extract query as. */
   compileQueryName: string;
   /** Where its query is declared: a file URL and a zero-based line. */
   at: { url: string; line: number };
   /**
    * How its file is compiled to answer the target from its stored copy:
    * the text from `start` to `end` (UTF-16 offsets into the file) replaced
    * by `text`, which reads `<connection>.table('<target>')`. A named query
    * and a query-shaped source are re-rooted in the text; a view is re-rooted
    * per query (a view cannot be made to read another table).
    */
   reroot?: { start: number; end: number; text: string };
   /** A view target's source, and its view: where their names are (url, 0-based line and column). */
   sourceAt?: { url: string; line: number; character: number };
   viewAt?: { url: string; line: number; character: number };
   /**
    * The generated named query a view target's calls are re-rooted on,
    * defined after its source's statement; hidden from discovery, and never
    * a name a caller may use.
    */
   generatedQuery?: string;
}

/** One finding an extract's describe found of its origin, with its fixes. */
interface OriginFinding {
   code: string;
   message: string;
   why?: string;
   detail?: string;
   fix?: components["schemas"]["ExtractFix"][];
}

/** Why a declaration cannot be bound: each one fails the package's load. */
export interface ExtractFinding {
   code: string;
   modelPath: string;
   message: string;
   line?: number;
   /** For an operator: what the message leaves out, in full. */
   detail?: string;
   /** The connection the finding is about, when it names one. */
   connection?: string;
   /** The target the declaration's `into=` names, when it parsed. */
   into?: { connection: string; table: string };
}

/**
 * A stored source over an extract's reader (`extract_reader_stored`): refused
 * alone in the build plan, with a load warning; never a load failure.
 */
interface ExtractReaderStored {
   modelPath: string;
   /** The stored source's declared name. */
   sourceName: string;
   /** 0-based line of its definition. */
   line: number;
   message: string;
}

/**
 * A model-level query that refines a named query target before any later
 * stage (`query: r is q + { … }`), or a view target's head call in place
 * (`query: x is s -> v + { … }`), read from the parse tree: its
 * refinements' text, which the binder compiles against the copy's outputs
 * before the package compiles, so one the copy cannot take fails the load
 * in the target's names. Its where: rule is read from the compiled model
 * (extract_query_checks.ts).
 */
interface ExtractModelRefinement {
   modelPath: string;
   /** 0-based line of its definition. */
   line: number;
   /** The refining query's name. */
   name: string;
   /** The target it refines. */
   declaration: ExtractDeclaration;
   /**
    * Each refinement's text, as the author wrote it, innermost first: what
    * the binder compiles against the copy's outputs.
    */
   refinements: string[];
}

export interface ExtractScan {
   declarations: ExtractDeclaration[];
   /** Model-level refinements of named query and view targets, each compiled against its copy at load. */
   modelRefinements?: ExtractModelRefinement[];
   findings: ExtractFinding[];
   /** Stored sources over an extract's readers, each refused alone. */
   readerStored?: ExtractReaderStored[];
   /** The text each declaring or calling file was scanned from, by package-relative path. */
   texts?: ReadonlyMap<string, string>;
   /**
    * How each file compiles to answer extract targets from their stored
    * copies: edits to its scanned text (UTF-16 offsets), each keeping the
    * replaced text's line breaks. Never written to disk.
    */
   rewrites?: ReadonlyMap<string, readonly TextEdit[]>;
   /**
    * The text on disk (or in the overlay) of each file whose retired
    * `storage=` declarations were rewritten: {@link texts} holds the
    * rewritten text, which is what is scanned and compiled.
    */
   originals?: ReadonlyMap<string, string>;
}

/** One edit of a file's text: `start` to `end` replaced by `text`. */
export interface TextEdit {
   start: number;
   end: number;
   text: string;
}

/** A scan of a package with no extract. */
export const NO_EXTRACTS: ExtractScan = Object.freeze({
   declarations: [],
   findings: [],
}) as ExtractScan;

/**
 * Cheap: whether text could hold an extract note, in every spelling Malloy
 * routes to `extract` (`#`, `##`, either opening a `|` block, then the route
 * in `()`, `[]`, `{}` or `<>`, then whitespace). Also matches one in a
 * comment or a string, which {@link declaresExtract} rules out.
 */
const EXTRACT_NOTE =
   /##?\|?(?:\(extract\)|\[extract\]|\{extract\}|<extract>)(?=\s|$)/;

// ---------------------------------------------------------------------------
// Malloy's parse, read by accessor (a minifying bundler renames classes) and
// by the lexer's symbolic token names (stable across Malloy releases).
// ---------------------------------------------------------------------------

interface ParseToken {
   type: number;
   text?: string;
   start: number;
   stop: number;
   line: number;
   channel?: number;
   tokenIndex: number;
}

type ParseNode = Record<string, unknown> & {
   start?: ParseToken;
   stop?: ParseToken;
};

function call<T>(node: ParseNode | undefined, name: string): T | undefined {
   if (!node) return undefined;
   const accessor = node[name];
   return typeof accessor === "function"
      ? (accessor.call(node) as T)
      : undefined;
}

function callList(node: ParseNode | undefined, name: string): ParseNode[] {
   const out = call<ParseNode[] | ParseNode>(node, name);
   if (!out) return [];
   return Array.isArray(out) ? out : [out];
}

/** The tokens and tree of one file, and how to read them. */
interface ParsedFile {
   url: string;
   modelPath: string;
   text: string;
   root: ParseNode;
   tokens: ParseToken[];
   symbol: (token: ParseToken) => string;
   /** UTF-16 index of a code point index (ANTLR indexes code points). */
   at: (codePoint: number) => number;
   /** The parse logged an error: its compile reports it. */
   syntaxError: boolean;
}

function codePointMap(text: string): Int32Array {
   const map = new Int32Array([...text].length + 1);
   let cp = 0;
   for (let i = 0; i < text.length; ) {
      map[cp++] = i;
      i += (text.codePointAt(i) as number) > 0xffff ? 2 : 1;
   }
   map[cp] = text.length;
   return map;
}

function parseFile(
   url: string,
   modelPath: string,
   text: string,
): ParsedFile | undefined {
   const translator = new MalloyTranslator(url, null, {
      urls: { [url]: text },
   });
   const step = translator.parseStep.step(translator);
   const parse = step.parse;
   if (!parse) return undefined;
   const stream = parse.tokenStream as unknown as {
      tokenSource?: {
         vocabulary?: { getSymbolicName(type: number): string | null };
      };
      getTokens?: () => ParseToken[];
   };
   const vocabulary = stream.tokenSource?.vocabulary;
   const tokens = stream.getTokens?.();
   if (!vocabulary || !tokens) return undefined;
   const map = codePointMap(text);
   return {
      url,
      modelPath,
      text,
      root: parse.root as unknown as ParseNode,
      tokens,
      symbol: (token) => vocabulary.getSymbolicName(token.type) ?? "",
      at: (cp) => map[Math.min(cp, map.length - 1)],
      syntaxError: (step.problems ?? []).some((p) => p.severity === "error"),
   };
}

/** The tokens that open a note, which carry its route. */
const NOTE_OPENERS = new Set([
   "ANNOTATION",
   "DOC_ANNOTATION",
   "BLOCK_ANNOTATION_BEGIN",
   "DOC_BLOCK_ANNOTATION_BEGIN",
]);

/**
 * Whether Malloy text holds an extract note: a note token Malloy routes to
 * `extract`, never text in a comment or a string. Text that does not parse
 * is read as holding one.
 */
export function declaresExtract(text: string): boolean {
   if (!EXTRACT_NOTE.test(text)) return false;
   const notes = noteOpenersIn(text);
   return notes === undefined || declaresRoute(notes, EXTRACT_ROUTE);
}

/** Whether the author's text declares a table that a run builds, of any kind, or does not say. */
export function declaresStoredTable(text: string): boolean {
   const notes = noteOpenersIn(text);
   return (
      notes === undefined ||
      STORED_ROUTES.some((route) => declaresRoute(notes, route))
   );
}

/**
 * What `text` imports, as it writes them: read from its plain quoted strings,
 * never parsed. Undefined where only a parse can say, as for a `"""` path.
 */
export function importedIn(text: string): string[] | undefined {
   const plain = [...text.matchAll(IMPORT_STRING)];
   if ((text.match(IMPORT_KEYWORD) ?? []).length > plain.length) {
      return undefined;
   }
   return plain.flatMap(([, quoted]) => {
      try {
         return [stringValue(quoted)];
      } catch {
         return [];
      }
   });
}

/** {@link declaresExtract}, or perhaps the retired `storage=`, which a scan refuses. */
export const mayDeclareExtract = (text: string): boolean =>
   declaresExtract(text) || MAY_DECLARE_STORAGE.test(text);

/**
 * The opening text of every note Malloy reads in `text` (a line note whole,
 * a block note's first line, which carries its route), never text in a
 * comment or a string; undefined when the text does not parse.
 */
export function noteOpenersIn(text: string): string[] | undefined {
   const file = parseFile("internal://notes.malloy", "notes.malloy", text);
   if (!file) return undefined;
   return file.tokens
      .filter((token) => NOTE_OPENERS.has(file.symbol(token)))
      .map((token) => token.text ?? "");
}

/**
 * Whether Malloy text has a syntax error. Its compile then fails with that
 * error, so nothing in it is ever compiled: a guard refusing an unbound
 * extract note in it lets the compile report the author's own errors.
 */
export function hasSyntaxError(text: string): boolean {
   return (
      parseFile("internal://extract.malloy", "extract.malloy", text)
         ?.syntaxError === true
   );
}

/** A file's text digest, as {@link boundExtractFiles} names it. */
export function extractTextDigest(text: string): string {
   return sha256Hex(text);
}

/**
 * The files `scan` read, each with the digest of its text as read (before
 * the scan's own rewrites: a query-rooted source's `-> { select: * }`, a
 * `storage=` declaration's extract). A compile that reads any other text
 * holding an extract note refuses it ({@link unboundExtractMessage}):
 * whatever way the compile reached the file, a declaration the scan did not
 * bind is never compiled live.
 */
export function boundExtractFiles(
   scan: ExtractScan,
): { modelPath: string; sha256: string }[] {
   return [...(scan.texts ?? [])].map(([modelPath, text]) => ({
      modelPath,
      sha256: extractTextDigest(scan.originals?.get(modelPath) ?? text),
   }));
}

/** Why a compile refuses `modelPath`, whose extract note the load did not bind. */
export function unboundExtractMessage(modelPath: string): string {
   return `${modelPath}: [extract-invalid] declares an extract the package's load did not bind, so it is never compiled: import the file by its relative path in a plain quoted string, from a model or a notebook cell of the package`;
}

/**
 * The UTF-16 spans of `text`'s `#@` notes, as Malloy's lexer reads them
 * (ANNOTATION tokens; never a `#@` inside a string), each up to its line's
 * end; undefined when `text` does not parse.
 */
export function persistNoteSpans(
   text: string,
): [from: number, to: number][] | undefined {
   const file = parseFile("internal://notes.malloy", "notes.malloy", text);
   if (!file) return undefined;
   const out: [number, number][] = [];
   let depth = 0;
   for (const token of file.tokens) {
      const symbol = file.symbol(token);
      if ((token.channel ?? 0) === 0 && symbol !== "ANNOTATION") {
         // `{`, and a `.sql()` embed's `%{`, open a block; `}` closes either.
         if (symbol === "OCURLY" || symbol === "OPEN_CODE") depth++;
         else if (symbol === "CCURLY") depth--;
      }
      // Source-level notes only, the ones a variant blanks: outside every
      // block, never a view's or a field's.
      if (symbol !== "ANNOTATION" || depth !== 0) continue;
      // Up to the line break; a CRLF's \r is the note's, as the
      // compiler's span (which a variant blanks) has it.
      const note = (token.text ?? "").replace(/\n$/, "");
      if (!note.startsWith("#@")) continue;
      const from = file.at(token.start);
      out.push([from, from + note.length]);
   }
   return out;
}

/** The source text of `node`. */
function textOf(file: ParsedFile, node: ParseNode | undefined): string {
   if (!node?.start || !node.stop) return "";
   return file.text.slice(
      file.at(node.start.start),
      file.at(node.stop.stop + 1),
   );
}

/** An identifier's name, with Malloy's own backtick decoding. */
function idName(file: ParsedFile, node: ParseNode | undefined): string {
   const text = textOf(file, node);
   return text.startsWith("`") ? ParseUtil.parseString(text, "`") : text;
}

/** A Malloy string literal's value: a short string, or its quotes as written. */
function stringValue(text: string): string {
   const quote = text[0];
   if (quote === '"' || quote === "'" || quote === "`") {
      return ParseUtil.parseString(text, quote);
   }
   return text;
}

/** An import's path as written: a short string, or a `"""` one. */
function importPathOf(text: string): string {
   return text.startsWith('"""') ? text.slice(3, -3) : stringValue(text);
}

/** What an extract's text resolves an import to: a file's URL only when neither holds a character a URL escapes. */
function plainImportUrl(text: string, from: string): string | undefined {
   try {
      return decodeURI(new URL(stringValue(text), from).toString());
   } catch {
      return undefined;
   }
}

/** Tokens that are notes, not definition. */
const NOTE_TOKENS = new Set([
   "ANNOTATION",
   "DOC_ANNOTATION",
   "BLOCK_ANNOTATION_BEGIN",
   "BLOCK_ANNOTATION_TEXT",
   "BLOCK_ANNOTATION_END",
   "DOC_BLOCK_ANNOTATION_BEGIN",
]);

/** The default-channel tokens of `node`, notes dropped. */
function codeTokens(file: ParsedFile, node: ParseNode): ParseToken[] {
   if (!node.start || !node.stop) return [];
   const from = node.start.tokenIndex;
   const to = node.stop.tokenIndex;
   const out: ParseToken[] = [];
   for (let i = from; i <= to; i++) {
      const token = file.tokens[i];
      if (!token || (token.channel ?? 0) !== 0) continue;
      if (NOTE_TOKENS.has(file.symbol(token))) continue;
      out.push(token);
   }
   return out;
}

/** `node` canonical: its code tokens, one space apart. */
function canonicalText(file: ParsedFile, node: ParseNode): string {
   return codeTokens(file, node)
      .map((t) => t.text ?? "")
      .join(" ");
}

/**
 * `text`, canonical, with each raw SQL string spaced as its author wrote it:
 * canonical text puts one space after the string's opening and one after each
 * query embedded in it, which are then the SQL's.
 */
export function sqlAsWritten(text: string): string {
   if (!text.includes('"""')) return text;
   const file = parseFile("internal://canonical.malloy", "", text);
   if (!file) return text;
   let out = "";
   let from = 0;
   /** Each open brace: whether it embeds a query in SQL. */
   const embeds: boolean[] = [];
   for (const token of file.tokens) {
      const symbol = file.symbol(token);
      if (symbol === "OCURLY" || symbol === "OPEN_CODE") {
         embeds.push(symbol === "OPEN_CODE");
      }
      const sqlFollows =
         symbol === "SQL_BEGIN" || (symbol === "CCURLY" && embeds.pop());
      if (!sqlFollows) continue;
      const end = file.at(token.stop + 1);
      if (text[end] !== " ") continue;
      out += text.slice(from, end);
      from = end + 1;
   }
   return out + text.slice(from);
}

/** A terminal node's text. */
function terminalText(node: unknown): string {
   const n = node as { getText?: () => string; symbol?: { text?: string } };
   return n?.symbol?.text ?? n?.getText?.() ?? "";
}

/**
 * Python `textwrap.dedent` over a block note's body lines, as Malloy reads a
 * `#|…|#` note (its parse utilities' `dedentBlockLines`).
 */
function dedentBlockLines(lines: string[]): string {
   let common: string | undefined;
   for (const line of lines) {
      const content = line.replace(/\r?\n$/, "");
      if (!/\S/.test(content)) continue;
      const indent = /^[ \t]*/.exec(content)![0];
      if (common === undefined) {
         common = indent;
         continue;
      }
      let n = 0;
      while (
         n < common.length &&
         n < indent.length &&
         common[n] === indent[n]
      ) {
         n++;
      }
      common = common.slice(0, n);
      if (common === "") break;
   }
   const prefix = common ?? "";
   return lines
      .map((line) =>
         prefix !== "" && line.startsWith(prefix)
            ? line.slice(prefix.length)
            : line,
      )
      .join("");
}

/**
 * The note texts of a `tags` node, each with its zero-based line, as Malloy
 * builds a note's text (its parse utilities' `readAnnotation`): a line note
 * as written, a block note its opener and its dedented body, line ends LF.
 */
function noteTexts(
   file: ParsedFile,
   tags: ParseNode | undefined,
): StorageNote[] {
   return callList(tags, "annotation").map((note) => {
      const line = (note.start?.line ?? 1) - 1;
      // Its span, up to its line break, which a line note's token holds.
      const start = note.start ? file.at(note.start.start) : 0;
      const end =
         start +
         (note.start && note.stop
            ? file.text
                 .slice(start, file.at(note.stop.stop + 1))
                 .replace(/\r?\n$/, "").length
            : 0);
      const plain = call<unknown>(note, "ANNOTATION");
      if (plain) {
         return {
            text: terminalText(plain).replace(/\r\n/g, "\n"),
            line,
            start,
            end,
         };
      }
      const block = call<ParseNode>(note, "blockAnnotation");
      const begin = terminalText(call(block, "BLOCK_ANNOTATION_BEGIN"));
      const body = callList(block, "BLOCK_ANNOTATION_TEXT").map(terminalText);
      const text = (begin + dedentBlockLines(body))
         .replace(/\r?\n$/, "")
         .replace(/\r\n/g, "\n");
      return { text, line, start, end };
   });
}

// ---------------------------------------------------------------------------
// One file's statements.
// ---------------------------------------------------------------------------

interface Definition {
   name: string;
   kind: "query" | "source" | "view";
   /** The definition node (`topLevelQueryDef`, `sourceDefinition`, `exploreQueryDef`). */
   node: ParseNode;
   /** A view's source. */
   parent?: string;
   /** A query-shaped source's query: its expression before any `extend`. */
   queryNode?: ParseNode;
   /** Where its name is, as Malloy's IR records a definition's `location`. */
   nameAt?: { line: number; character: number };
   /** UTF-16 offset just past its statement (a `source:` or `query:` statement's end). */
   statementEnd?: number;
   /** Its expression's first token (a query's or a source's), for a call at its head. */
   exprStart?: number;
   /** Its notes: the block's, then its own, then those around `is`. */
   blockNotes: StorageNote[];
   notes: StorageNote[];
   /** The name its expression starts from, when it starts from a name. */
   head?: string;
   /** The UTF-16 offset just past that name (and its arguments). */
   headEnd?: number;
   /** How the expression goes on from that name. */
   headOp?: "alias" | "refine" | "arrow" | "other";
}

interface FileStatements {
   file: ParsedFile;
   definitions: Definition[];
   /** The file's compiler flags (`##!` notes), which its definitions compile under. */
   flags: string[];
   /** The access-gate routes its model-level (`##`) notes carry: every source it declares is gated. */
   modelGates: string[];
   /** The texts of its model-level (`##`) notes on an access-gate route. */
   modelGateTexts: string[];
   /**
    * Each import: its resolved URL, and its selected names (local -> remote),
    * if selective. `unread`: a path an extract's text does not follow, one
    * with a character a URL escapes, or a `"""` one.
    */
   imports: { url: string; select?: Map<string, string>; unread?: true }[];
   /** The names its `export { … }` statements list; undefined when it has none, and exports its own definitions. */
   exports?: Set<string>;
}

/** The leftmost name of a source or query expression, and how it goes on. */
function headOf(
   file: ParsedFile,
   expr: ParseNode | undefined,
): Pick<Definition, "head" | "headEnd" | "headOp"> {
   let node = expr;
   let arrow = false;
   let refine = false;
   let other = false;
   for (let depth = 0; node && depth < 64; depth++) {
      const id = call<ParseNode>(node, "id");
      const inner = callList(node, "sqExpr");
      if (id && inner.length === 0) {
         const headOp = arrow
            ? "arrow"
            : other
              ? "other"
              : refine
                ? "refine"
                : "alias";
         return {
            head: idName(file, id),
            ...(node.stop ? { headEnd: file.at(node.stop.stop + 1) } : {}),
            headOp,
         };
      }
      // A composite, or a table, `.sql()` or `.virtual()`: no single head.
      if (inner.length !== 1) return {};
      if (call(node, "ARROW")) arrow = true;
      else if (call(node, "PLUS")) refine = true;
      else if (!call(node, "OPAREN")) other = true;
      node = inner[0];
   }
   return {};
}

/**
 * The refinements an expression applies to its head itself, before any
 * later stage (`q + { … } + { … }`, not `q -> { … } + { … }`), from the
 * parse tree; undefined when it has no single head.
 */
function headRefinementsOf(
   expr: ParseNode | undefined,
): ParseNode[] | undefined {
   let node = expr;
   let sinceArrow: ParseNode[] = [];
   for (let depth = 0; node && depth < 64; depth++) {
      const inner = callList(node, "sqExpr");
      if (call(node, "id") && inner.length === 0) return sinceArrow;
      if (inner.length !== 1) return undefined;
      if (call(node, "ARROW")) sinceArrow = [];
      else if (call(node, "PLUS")) {
         const seg = call<ParseNode>(node, "segExpr");
         if (seg) sinceArrow.push(seg);
      }
      node = inner[0];
   }
   return undefined;
}

/**
 * A head call of a view refined in place (`s -> v + { … } + { … }`), from
 * the parse tree: its source's name, its view's, and each refinement,
 * innermost first; undefined for any other expression, a later stage
 * after the call (`s -> v -> { … }`) included.
 */
function viewRefinementsOf(
   file: ParsedFile,
   expr: ParseNode | undefined,
): { source: string; view: string; segs: ParseNode[] } | undefined {
   if (!expr || !call(expr, "ARROW")) return undefined;
   const head = callList(expr, "sqExpr");
   if (head.length !== 1) return undefined;
   const id = call<ParseNode>(head[0], "id");
   if (!id || callList(head[0], "sqExpr").length > 0) return undefined;
   const segs: ParseNode[] = [];
   let node = call<ParseNode>(expr, "segExpr");
   for (let depth = 0; node && depth < 64; depth++) {
      const parts = callList(node, "segExpr");
      if (call(node, "PLUS") && parts.length === 2) {
         segs.unshift(parts[1]);
         node = parts[0];
         continue;
      }
      if (segs.length === 0) return undefined;
      const names = callList(call<ParseNode>(node, "fieldPath"), "fieldName");
      if (names.length !== 1) return undefined;
      return {
         source: idName(file, id),
         view: idName(file, call(names[0], "id")),
         segs,
      };
   }
   return undefined;
}

function statementsOf(file: ParsedFile): FileStatements {
   const definitions: Definition[] = [];
   const imports: FileStatements["imports"] = [];
   let exports: Set<string> | undefined;
   const flags: string[] = [];
   const modelNotes: { text: string; line: number }[] = [];
   for (const statement of callList(file.root, "malloyStatement")) {
      for (const note of callList(
         call(statement, "docAnnotations"),
         "docAnnotation",
      )) {
         const plain = call<unknown>(note, "DOC_ANNOTATION");
         let text: string;
         if (plain) {
            text = terminalText(plain);
         } else {
            // A `##|…|#` block, read as Malloy reads one.
            const block = call<ParseNode>(note, "docBlockAnnotation") ?? note;
            const begin = terminalText(
               call(block, "DOC_BLOCK_ANNOTATION_BEGIN"),
            );
            const body = callList(block, "BLOCK_ANNOTATION_TEXT").map(
               terminalText,
            );
            text = begin + dedentBlockLines(body);
         }
         text = text.replace(/\r\n/g, "\n");
         if (text.startsWith("##!")) flags.push(text.replace(/\r?\n$/, ""));
         else {
            modelNotes.push({
               text: text.replace(/\r?\n$/, ""),
               line: (note.start?.line ?? 1) - 1,
            });
         }
      }
      const importStatement = call<ParseNode>(statement, "importStatement");
      if (importStatement) {
         const urlText = textOf(file, call(importStatement, "importURL"));
         let resolved: string | undefined;
         try {
            resolved = overlayKey(
               decodeURI(new URL(importPathOf(urlText), file.url).toString()),
            );
         } catch {
            resolved = undefined;
         }
         if (resolved) {
            const selectNode = call<ParseNode>(importStatement, "importSelect");
            let select: Map<string, string> | undefined;
            if (selectNode) {
               select = new Map();
               for (const item of callList(selectNode, "importItem")) {
                  const ids = callList(item, "id");
                  const local = idName(file, ids[0]);
                  select.set(local, ids[1] ? idName(file, ids[1]) : local);
               }
            }
            imports.push({
               url: resolved,
               ...(select ? { select } : {}),
               ...(plainImportUrl(urlText, file.url) === resolved
                  ? {}
                  : { unread: true }),
            });
         }
         continue;
      }
      const exportStatement = call<ParseNode>(statement, "exportStatement");
      if (exportStatement) {
         exports ??= new Set();
         for (const item of callList(exportStatement, "exportItem")) {
            exports.add(idName(file, call(item, "id")));
         }
         continue;
      }
      const defineQuery = call<ParseNode>(statement, "defineQuery");
      const queryDefs = call<ParseNode>(defineQuery, "topLevelQueryDefs");
      if (queryDefs) {
         const blockNotes = noteTexts(file, call(queryDefs, "tags"));
         for (const def of callList(queryDefs, "topLevelQueryDef")) {
            const isDefine = call<ParseNode>(def, "isDefine");
            const nameNode = call<ParseNode>(call(def, "queryName"), "id");
            definitions.push({
               name: idName(file, nameNode),
               kind: "query",
               node: def,
               ...positionsOf(file, statement, nameNode, call(def, "sqExpr")),
               blockNotes,
               notes: [
                  ...noteTexts(file, call(def, "tags")),
                  ...callList(isDefine, "tags").flatMap((t) =>
                     noteTexts(file, t),
                  ),
               ],
               ...headOf(file, call(def, "sqExpr")),
            });
         }
         continue;
      }
      const defineSource = call<ParseNode>(statement, "defineSourceStatement");
      if (defineSource) {
         const blockNotes = noteTexts(file, call(defineSource, "tags"));
         for (const def of callList(
            call(defineSource, "sourcePropertyList"),
            "sourceDefinition",
         )) {
            const isDefine = call<ParseNode>(def, "isDefine");
            const nameNode = call<ParseNode>(call(def, "sourceNameDef"), "id");
            const name = idName(file, nameNode);
            const expr = call<ParseNode>(call(def, "sqExplore"), "sqExpr");
            const queryNode = queryOfSource(expr);
            definitions.push({
               name,
               kind: "source",
               node: def,
               ...positionsOf(file, statement, nameNode, expr),
               blockNotes,
               notes: [
                  ...noteTexts(file, call(def, "tags")),
                  ...callList(isDefine, "tags").flatMap((t) =>
                     noteTexts(file, t),
                  ),
               ],
               ...(queryNode ? { queryNode } : {}),
               ...headOf(file, expr),
            });
            definitions.push(...viewsOf(file, def, name));
         }
      }
   }
   return {
      file,
      definitions,
      imports,
      ...(exports ? { exports } : {}),
      flags,
      modelGates: gateRoutesOf(file, [], modelNotes),
      modelGateTexts: modelNotes
         .filter((n) => gateRoutesOf(file, [], [n]).length > 0)
         .map((n) => n.text),
   };
}

/**
 * Where `token` is, as Malloy's IR records a location: its 0-based line, and
 * its offset in that line's text.
 */
function positionOfToken(
   file: ParsedFile,
   token: ParseToken,
): { line: number; character: number } {
   // Malloy's IR counts a location's column in code points, as the lexer
   // does: never UTF-16 units, which an astral character counts twice.
   const offset = file.at(token.start);
   const lineStart = file.text.lastIndexOf("\n", offset - 1) + 1;
   return {
      line: token.line - 1,
      character: [...file.text.slice(lineStart, offset)].length,
   };
}

/** {@link Definition}'s name position, statement end and expression start. */
function positionsOf(
   file: ParsedFile,
   statement: ParseNode,
   nameNode: ParseNode | undefined,
   expr: ParseNode | undefined,
): Pick<Definition, "nameAt" | "statementEnd" | "exprStart"> {
   return {
      ...(nameNode?.start
         ? { nameAt: positionOfToken(file, nameNode.start) }
         : {}),
      ...(statement.stop
         ? { statementEnd: file.at(statement.stop.stop + 1) }
         : {}),
      ...(expr?.start ? { exprStart: expr.start.tokenIndex } : {}),
   };
}

/**
 * A query-shaped source's query: its expression when it is `x -> { … }`,
 * or the expression an `extend` or `include` of one extends; undefined for
 * a table-shaped source (a table, a `.sql()`, an `extend` or refinement of
 * a source).
 */
function queryOfSource(expr: ParseNode | undefined): ParseNode | undefined {
   let node = expr;
   for (let depth = 0; node && depth < 64; depth++) {
      if (call(node, "ARROW")) return node;
      const inner = callList(node, "sqExpr");
      // Only through an `extend`, an `include` or parentheses: a
      // refinement is no query.
      if (
         inner.length !== 1 ||
         !(
            call(node, "exploreProperties") ||
            call(node, "includeBlock") ||
            call(node, "OPAREN")
         )
      ) {
         return undefined;
      }
      node = inner[0];
   }
   return undefined;
}

/** The views `source` (named `parent`) declares in its own `extend { … }`. */
function viewsOf(
   file: ParsedFile,
   source: ParseNode,
   parent: string,
): Definition[] {
   const out: Definition[] = [];
   const walk = (node: ParseNode, depth: number) => {
      if (depth > 64) return;
      const list = call<ParseNode>(node, "subQueryDefList");
      if (list) {
         const blockNotes = noteTexts(file, call(node, "tags"));
         for (const def of callList(list, "exploreQueryDef")) {
            const isDefine = call<ParseNode>(def, "isDefine");
            const nameNode = call<ParseNode>(
               call(def, "exploreQueryNameDef"),
               "id",
            );
            out.push({
               name: idName(file, nameNode),
               kind: "view",
               node: def,
               parent,
               ...(nameNode?.start
                  ? { nameAt: positionOfToken(file, nameNode.start) }
                  : {}),
               blockNotes,
               notes: [
                  ...noteTexts(file, call(def, "tags")),
                  ...callList(isDefine, "tags").flatMap((t) =>
                     noteTexts(file, t),
                  ),
               ],
            });
         }
         return;
      }
      // A join's own source is not `parent`: a view declared in it is no
      // view of `parent`'s.
      if (call<ParseNode>(node, "joinNameDef")) return;
      for (const child of (node as { children?: ParseNode[] }).children ?? []) {
         if (child && typeof child === "object") walk(child, depth + 1);
      }
   };
   walk(source, 0);
   return out;
}

/**
 * Where the typed `query_metadata.<property>` value in effect on `def`'s
 * `#(extract)` notes, the one `message` (the declaration's finding) names,
 * is written: the note that last writes it, as MOTLY reads each one
 * (old_key_forms.ts), with its 0-based line in the file and the value to
 * write in its place. Undefined, so the finding keeps the declaration's
 * placement, when no note's own parse says.
 */
function typedQueryMetadataForm(
   def: Pick<Definition, "blockNotes" | "notes">,
   message: string,
): { line: number; rewrite: string } | undefined {
   const property = /`query_metadata\.([^`]+)`/.exec(message)?.[1];
   if (property === undefined) return undefined;
   const notes = [...def.blockNotes, ...def.notes].filter(
      (note) => routeOfNote(note.text.trimStart()) === EXTRACT_ROUTE,
   );
   const written = lastQueryMetadataWrite(
      notes.map((note) => payloadOfNote(note.text)),
      property,
   );
   if (!written?.form) return undefined;
   return {
      line: notes[written.index].line + written.form.line,
      rewrite: written.form.rewrite,
   };
}

/** The `#(extract)` tag on a definition's notes, as Malloy merges the route. */
function extractTag(
   file: ParsedFile,
   def: Definition,
):
   | {
        tag: Tag;
        /** Why the payload does not parse, each with its 0-based line. */
        problems: { message: string; line?: number }[];
        stored?: string;
     }
   | undefined {
   const note = (n: { text: string; line: number }) => ({
      text: n.text,
      at: {
         url: file.url,
         range: {
            start: { line: n.line, character: 0 },
            end: { line: n.line, character: 0 },
         },
      },
   });
   const annotations = new Annotations({
      blockNotes: def.blockNotes.map(note),
      notes: def.notes.map(note),
   } as unknown as ConstructorParameters<typeof Annotations>[0]);
   if (annotations.forRoute(EXTRACT_ROUTE).length === 0) return undefined;
   const parsed = readRoute(annotations, EXTRACT_ROUTE);
   // The stored-table annotation its own notes also declare, if any.
   const stored =
      annotations.forRoute("materialize").length > 0
         ? "#(materialize)"
         : declares(annotations, "@", "persist")
           ? "#@ persist"
           : undefined;
   return {
      tag: parsed.tag,
      problems: parsed.log
         .filter((m) => m.severity === "error")
         .map((m) => ({ message: m.message, line: m.at?.range.start.line })),
      ...(stored ? { stored } : {}),
   };
}

// ---------------------------------------------------------------------------
// The scan.
// ---------------------------------------------------------------------------

/**
 * `text`'s statements, or undefined when it does not parse into them (a
 * malformed import, say): it declares and imports nothing here, and its
 * compile reports why.
 */
function statementsOfText(
   url: string,
   modelPath: string,
   text: string,
): FileStatements | undefined {
   const file = parseFile(url, modelPath, text);
   if (!file) return undefined;
   try {
      return statementsOf(file);
   } catch {
      return undefined;
   }
}

/**
 * An `import "…"` statement's quoted path, in its plain forms (also matched
 * in a comment or a string, which costs a read): one with a comment, a quoted
 * name or a `"""` path is not matched.
 */
const IMPORT_STRING =
   /\bimport\s*(?:\{[^}`#/-]*\}\s*from\s*)?("(?:[^"\\\n]|\\.)+"|'(?:[^'\\\n]|\\.)+')/gi;

/** An `import` with a path, a list or a comment after it. */
const IMPORT_KEYWORD = /\bimport(?=\s*(?:["'{]|--|\/\/|\/\*))/gi;

/**
 * The files `text` (the file at `url`) imports, by path: its plain quoted
 * `import` strings, read without a parse, and what a parse finds when the
 * text holds an `import` that is not one. An import outside the package at
 * `root`, its compile refuses.
 */
function importedPathsOf(root: string, url: string, text: string): string[] {
   const plain = [...text.matchAll(IMPORT_STRING)];
   const all = text.match(IMPORT_KEYWORD) ?? [];
   const urls = plain.flatMap(([, quoted]) => {
      try {
         return [new URL(stringValue(quoted), url).toString()];
      } catch {
         return [];
      }
   });
   if (all.length > plain.length) {
      for (const imported of statementsOfText(url, "", text)?.imports ?? []) {
         urls.push(imported.url);
      }
   }
   const paths = new Set<string>();
   for (const imported of urls) {
      try {
         const abs = path.resolve(diskFile(root, imported));
         if (abs.startsWith(root + path.sep)) paths.add(abs);
      } catch {
         // Not a package file: its compile reports it.
      }
   }
   return [...paths];
}

/** A notebook's code cells, each as text; a notebook that does not parse, whole. */
function notebookCells(text: string, file: string): string[] {
   try {
      return parseMalloynb(text, file)
         .statements.filter((s) => s.type === MalloySQLStatementType.MALLOY)
         .map((s) => s.text);
   } catch {
      return [text];
   }
}

/** What the scan asks of the environment for `storage=` declarations and copied sources. */
export interface StorageScanContext extends StorageRewriteContext {
   /**
    * Each listed source's root in its file's compiled model, the files read
    * as they are before the rewrite through `read`; for a file that does
    * not compile, why. A declaration whose file is not compiled fails the
    * load: whether it converts is never decided from its text. `written` is
    * what the package declares as it is before the rewrite.
    */
   sourceRoots?(
      files: readonly StorageSourceFile[],
      read: (url: string) => Promise<string | undefined>,
      written: ExtractScan,
   ): Promise<SourceRoots>;
}

/** What the scan reads: the package's files, with any in-memory replacements. */
interface ExtractScanInput {
   packagePath: string;
   /**
    * Package-relative paths whose text replaces (or adds to) what is on
    * disk: a what-if compile's replacement and overlay.
    */
   overlay?: ReadonlyMap<string, string>;
   /**
    * Refuse each retired `storage=` declaration, naming the `#(extract)` to
    * write over the managed connections it names, and copy each hand-written
    * `#(extract)` source as a query (storage_rewrite.ts).
    */
   storage?: StorageScanContext;
}

/**
 * Every extract the package at `input.packagePath` declares, read from disk
 * now (and `input.overlay`), with a finding for each it cannot bind. A file
 * that does not parse declares nothing: its compile reports it.
 */
export async function scanExtracts(
   input: ExtractScanInput,
): Promise<ExtractScan> {
   const root = path.resolve(input.packagePath);
   const overlay = new Map<string, string>();
   for (const [rel, text] of input.overlay ?? []) {
      overlay.set(path.resolve(root, rel), text);
   }
   // A package whose files cannot be listed or read declares what it
   // cannot say: the scan throws, never reads as declaring nothing (a
   // denial of its targets would then deny none).
   const tree = await listPackageTree(root);
   const onDisk = tree.filter((f) => f.endsWith(MODEL_FILE_SUFFIX));
   const all = [
      ...new Set([...onDisk.map((f) => path.resolve(f)), ...overlay.keys()]),
   ];
   const texts = new Map<string, string>();
   const read = async (abs: string): Promise<string | undefined> => {
      if (texts.has(abs)) return texts.get(abs);
      const held = overlay.get(abs);
      const text = held ?? (await readIfPresent(root, abs));
      if (text !== undefined) texts.set(abs, text);
      return text;
   };
   const parsed = new Map<string, FileStatements | null>();
   const statementsAt = (abs: string, text: string) => {
      if (!parsed.has(abs)) {
         parsed.set(
            abs,
            statementsOfText(
               compileURL(path.relative(root, abs)).href,
               path.relative(root, abs).replace(/\\/g, "/"),
               text,
            ) ?? null,
         );
      }
      return parsed.get(abs) ?? undefined;
   };
   // Every file a compile can read: each model, and each file a model or a
   // notebook's code cell imports (whatever its name, a dot directory's
   // too), and theirs.
   const reached = new Set<string>();
   const reach = async (abs: string): Promise<void> => {
      if (reached.has(abs)) return;
      reached.add(abs);
      const text = await read(abs);
      if (text === undefined) return;
      const url = compileURL(path.relative(root, abs)).href;
      for (const imported of importedPathsOf(root, url, text)) {
         await reach(imported);
      }
   };
   for (const abs of all) await reach(abs);
   // A notebook's cells are compiled with the package but never bound: an
   // extract declared in one would read its target's name live.
   const notebooks: ExtractFinding[] = [];
   for (const file of tree.filter((f) => f.endsWith(NOTEBOOK_FILE_SUFFIX))) {
      const text = await readIfPresent(root, file);
      if (text === undefined) continue;
      const url = compileURL(path.relative(root, file)).href;
      const modelPath = path.relative(root, file).replace(/\\/g, "/");
      const cells = notebookCells(text, file);
      if (cells.some(declaresExtract)) {
         notebooks.push({
            code: "extract-in-notebook",
            modelPath,
            message:
               "#(extract) is declared in a notebook, where it is never bound: declare it in a .malloy file",
         });
      }
      for (const cell of cells) {
         for (const imported of importedPathsOf(root, url, cell)) {
            await reach(imported);
         }
      }
   }
   // Most packages declare none, and pay one read per file. One that does
   // is parsed whole: a refinement of an extract query may be in any
   // importer.
   const declares = [...reached].some((abs) => {
      const text = texts.get(abs);
      return (
         text !== undefined &&
         (declaresExtract(text) ||
            (input.storage !== undefined && MAY_DECLARE_STORAGE.test(text)))
      );
   });
   if (!declares) {
      // By file: the tree lists a directory in the order the filesystem does.
      notebooks.sort((x, y) => compareCodepoints(x.modelPath, y.modelPath));
      return notebooks.length > 0
         ? { declarations: [], findings: notebooks }
         : NO_EXTRACTS;
   }
   for (const abs of reached) {
      const text = texts.get(abs);
      if (text !== undefined) statementsAt(abs, text);
   }

   const packageWindow = await packageWindowOf(root);
   const declared = () =>
      declarationsOf(
         [...parsed.values()].filter((s): s is FileStatements => !!s),
         packageWindow,
      );

   // The retired storage= declarations, each refused with its rewrite. A
   // hand-written #(extract) source not written as a query is copied as one
   // when the compiler roots it on a query or a .sql() read.
   let storage: ReturnType<typeof retiredStorageFindings> | undefined;
   let queryRooted: ReturnType<typeof queryRootedExtracts> | undefined;
   if (input.storage) {
      const files = [...parsed.values()]
         .filter((s): s is FileStatements => !!s)
         .map((s) => ({ url: s.file.url, storage: storageFileOf(s) }));
      const declaring = files
         .map((f) => ({
            url: f.url,
            modelPath: f.storage.modelPath,
            sources: extractSources(f.storage),
         }))
         .filter((f) => f.sources.length > 0);
      // Each source's root is the compiler's answer, from the files as they
      // are before the copy.
      const roots: SourceRoots =
         declaring.length > 0 && input.storage.sourceRoots
            ? await input.storage.sourceRoots(
                 declaring,
                 async (url) => {
                    try {
                       const abs = path.resolve(diskFile(root, url));
                       return abs.startsWith(root + path.sep)
                          ? await read(abs)
                          : undefined;
                    } catch {
                       return undefined;
                    }
                 },
                 declared(),
              )
            : new Map();
      storage = retiredStorageFindings(
         files.map((f) => f.storage),
         input.storage,
      );
      queryRooted = queryRootedExtracts(
         files.map((f) => f.storage),
         roots,
      );
   }
   const allEdits = queryRooted?.edits ?? new Map();
   const originals = new Map<string, string>();
   for (const [modelPath, edits] of allEdits) {
      const abs = path.resolve(root, modelPath);
      const before = parsed.get(abs);
      if (!before) continue;
      let text = before.file.text;
      for (const e of [...edits].sort((a, b) => b.start - a.start)) {
         text = text.slice(0, e.start) + e.text + text.slice(e.end);
      }
      const file = parseFile(before.file.url, modelPath, text);
      if (!file) continue;
      originals.set(modelPath, before.file.text);
      parsed.set(abs, statementsOf(file));
   }
   const scan = declared();
   for (const u of queryRooted?.undecided ?? []) {
      const d = scan.declarations.find(
         (x) =>
            x.modelPath === u.modelPath &&
            x.targetKind === "source" &&
            x.sourceName === u.name,
      );
      if (d) d.shapeUndecided = { code: u.code, message: u.message };
   }
   // In a stable order, whichever file a load finished reading first: by
   // file, then line, in the order each file's findings were found.
   const files = [...parsed.values()].filter((s): s is FileStatements => !!s);
   const refused = new Set(filesRefused(files).map((f) => f.file.modelPath));
   const findings = [
      ...notebooks,
      ...(storage ?? []),
      ...(queryRooted?.findings ?? []),
      // One finding per source: its query-shape pass already said why.
      ...scan.findings.filter(
         (f) =>
            !(refused.has(f.modelPath) && f.code === "extract-refined") &&
            !queryRooted?.findings.some(
               (q) => q.modelPath === f.modelPath && q.line === f.line,
            ),
      ),
      ...files.flatMap(strayNoteFindings),
   ].sort(
      (x, y) =>
         compareCodepoints(x.modelPath, y.modelPath) ||
         (x.line ?? -1) - (y.line ?? -1),
   );
   return {
      ...scan,
      findings,
      ...(originals.size > 0 ? { originals } : {}),
   };
}

/** `statements` as the storage= rewrite reads them (storage_rewrite.ts). */
function storageFileOf(statements: FileStatements): StorageFile {
   const { file } = statements;
   const allNotes: StorageNote[] = [];
   for (const token of file.tokens) {
      if ((token.channel ?? 0) !== 0 || file.symbol(token) !== "ANNOTATION") {
         continue;
      }
      const text = (token.text ?? "").replace(/\r?\n$/, "");
      const start = file.at(token.start);
      allNotes.push({
         text,
         line: token.line - 1,
         start,
         end: start + text.length,
      });
   }
   return {
      modelPath: file.modelPath,
      text: file.text,
      allNotes,
      definitions: statements.definitions.map(
         (def): StorageDefinition => ({
            name: def.name,
            kind: def.kind,
            ...(def.parent !== undefined ? { parent: def.parent } : {}),
            line: (def.node.start?.line ?? 1) - 1,
            blockNotes: def.blockNotes,
            notes: def.notes,
            ...(def.kind === "source"
               ? { writtenAsQuery: def.queryNode !== undefined }
               : {}),
            ...(def.head !== undefined ? { head: def.head } : {}),
            ...(def.headEnd !== undefined ? { headEnd: def.headEnd } : {}),
            ...(def.kind === "source" ? sqlEndOf(file, def.node) : {}),
            span: {
               start: def.node.start ? file.at(def.node.start.start) : 0,
               end: def.node.stop ? file.at(def.node.stop.stop + 1) : 0,
            },
         }),
      ),
   };
}

/**
 * Where a source's own `.sql()` read ends, through any `extend`, `include`
 * or parentheses: where the storage= rewrite copies it as a query.
 */
function sqlEndOf(
   file: ParsedFile,
   source: ParseNode,
): Pick<StorageDefinition, "sqlEnd"> {
   let node = call<ParseNode>(call(source, "sqExplore"), "sqExpr");
   for (let depth = 0; node && depth < 64; depth++) {
      if (call(node, "sqlSource")) {
         return node.stop ? { sqlEnd: file.at(node.stop.stop + 1) } : {};
      }
      const inner = callList(node, "sqExpr");
      if (
         inner.length !== 1 ||
         !(
            call(node, "exploreProperties") ||
            call(node, "includeBlock") ||
            call(node, "OPAREN")
         )
      ) {
         return {};
      }
      node = inner[0];
   }
   return {};
}

/**
 * An `extract-invalid` finding for each extract note in `statements`'s file
 * that no definition carries (one on a `run:`, on a field, on the model):
 * nothing can bind it, and its target's readers would otherwise read the
 * managed connection's own table.
 */
function strayNoteFindings(statements: FileStatements): ExtractFinding[] {
   const { file, definitions } = statements;
   // A file that does not parse is its compile's to report: what carries
   // a note there is not known.
   if (file.syntaxError) return [];
   const carried = new Set(
      definitions.flatMap((d) =>
         [...d.blockNotes, ...d.notes].map((n) => n.line),
      ),
   );
   const findings: ExtractFinding[] = [];
   // The braces the note is inside: a source's extension, or a query's.
   const blocks: ("source" | "join" | "query")[] = [];
   let lastCode = "";
   /** A join's definition has begun, and its source's braces not yet opened. */
   let inJoin = false;
   for (let i = 0; i < file.tokens.length; i++) {
      const token = file.tokens[i];
      const symbol = file.symbol(token);
      if ((token.channel ?? 0) === 0 && !NOTE_TOKENS.has(symbol)) {
         if (symbol === "OCURLY" || symbol === "OPEN_CODE") {
            blocks.push(
               /^extend$/i.test(lastCode)
                  ? inJoin
                     ? "join"
                     : "source"
                  : (blocks.at(-1) ?? "query"),
            );
            inJoin = false;
            if (
               lastCode === "->" ||
               lastCode === "+" ||
               /^is$/i.test(lastCode)
            ) {
               blocks[blocks.length - 1] = "query";
            }
         } else if (symbol === "CCURLY") {
            blocks.pop();
            inJoin = false;
         }
         if (/^join_(one|many|cross)\s*:?$/i.test(token.text ?? "")) {
            inJoin = true;
         }
         lastCode = token.text ?? "";
      }
      if (!NOTE_OPENERS.has(symbol)) continue;
      const text = token.text ?? "";
      const line = token.line - 1;
      if (carried.has(line) || !isExtractNote(text)) continue;
      const code = (t: ParseToken) =>
         (t.channel ?? 0) === 0 &&
         !NOTE_TOKENS.has(file.symbol(t)) &&
         file.symbol(t) !== "EOF";
      const next = file.tokens.slice(i + 1).find(code)?.text ?? "";
      const previous = file.tokens.slice(0, i).reverse().find(code)?.text ?? "";
      const where = strayNotePlace(text, blocks.at(-1), previous, next);
      findings.push({
         code: "extract-invalid",
         modelPath: file.modelPath,
         line,
         message: `#(extract) ${where} is not read: an extract annotates a named query, a view, or a source written as a query (source: s is … -> { … }), so move it onto one`,
      });
   }
   return findings;
}

/**
 * Where a stray extract note sits, for its finding: from its own text, the
 * braces it is inside (a source's extension or a query's), and the code
 * tokens before and after it.
 */
function strayNotePlace(
   text: string,
   block: "source" | "join" | "query" | undefined,
   previous: string,
   next: string,
): string {
   const is = (word: string, token: string) =>
      new RegExp(`^${word}\\s*:?$`, "i").test(token);
   if (text.startsWith("##")) return "on the model";
   if (is("run", previous) || is("run", next)) return "on a run: statement";
   if (is("import", next)) return "on an import";
   if (/^join_(one|many|cross)\s*:?$/i.test(next)) return "on a join";
   // A view no definition carries: one a join's source or a query
   // declares, or one a query nests.
   if (is("view", next) || is("nest", next)) {
      return block === "join"
         ? "on a view inside a join"
         : "on a view inside a query";
   }
   if (block === "query") return "on a query stage";
   if (block === "source" || block === "join") return "on a field";
   return "where no definition carries it";
}

/** Whether note text `text` is routed to `extract`, as Malloy routes it. */
function isExtractNote(text: string): boolean {
   return declaresRoute([text], EXTRACT_ROUTE);
}

/**
 * The package's `materialization.freshness.window` in `publisher.json`, the
 * least specific layer of an extract's window; undefined when it sets none
 * (or the manifest does not parse, which the package's load reports).
 */
async function packageWindowOf(root: string): Promise<string | undefined> {
   let read: PackageManifestRead;
   try {
      read = await readPackageManifest(root);
   } catch (error) {
      // No manifest: no package window. Any other failure to read it throws.
      const code = (error as { code?: unknown }).code;
      if (code === "ENOENT" || code === "ENOTDIR") return undefined;
      throw error;
   }
   if (!("manifest" in read)) return undefined;
   const materialization = read.manifest.materialization as
      | { freshness?: { window?: unknown } }
      | undefined;
   const window = materialization?.freshness?.window;
   return typeof window === "string" ? window : undefined;
}

/**
 * The text of package file `abs`, or undefined when there is none (an import
 * of a file that does not exist, which its compile reports). Any other
 * failure to read it throws.
 */
async function readIfPresent(
   root: string,
   abs: string,
): Promise<string | undefined> {
   try {
      return await readPackageURL(root, pathToFileURL(abs));
   } catch (error) {
      // Missing, or a link out of the package: its compile says so.
      if (error instanceof ImportOutsidePackageError) return undefined;
      const code = (error as { code?: unknown }).code;
      if (code === "ENOENT" || code === "ENOTDIR") return undefined;
      throw error;
   }
}

/** A package's files by URL. */
type StatementsByUrl = Pick<ReadonlyMap<string, FileStatements>, "get">;

/**
 * The files that no compile accepts, because their import statements, or those
 * of a file they import, lead out of the compile folder: the package's reader
 * refuses that import and says why, so a target one of them does not find is
 * left to that message. A file nothing compiles counts for itself alone.
 */
function filesRefused(files: readonly FileStatements[]): FileStatements[] {
   const byUrl = new Map(files.map((f) => [f.file.url, f]));
   const leadsOut = (url: string) => {
      try {
         return !isCompileFile(fileURLToPath(url));
      } catch {
         return false;
      }
   };
   const refused = (file: FileStatements, seen: Set<FileStatements>): boolean =>
      !seen.has(file) &&
      !!seen.add(file) &&
      file.imports.some(({ url }) => {
         const imported = byUrl.get(url);
         return leadsOut(url) || (!!imported && refused(imported, seen));
      });
   return files.filter((file) => refused(file, new Set()));
}

/** The definitions a file names, by the name it reads each by. */
type Scope = Map<string, { file: FileStatements; def: Definition }>;

/**
 * The definitions visible by name in each file, as Malloy resolves them: its
 * own, and what each file it imports exports. A file with an `export { … }`
 * exports the names it lists, those it imports itself included, each found
 * in the file that declares it; one with none exports its own definitions.
 * Each file's scope is read once, and shared: never change one.
 *
 * `directly`: what an extract's text follows, each imported file's own
 * definitions, none it re-exports and none of an `unread` import.
 */
function scopesOf(
   byUrl: StatementsByUrl,
   directly = false,
): (file: FileStatements) => Scope {
   const held = new Map<FileStatements, Scope>();
   // A view is its source's, never a top-level name.
   const ownOf = (file: FileStatements): Scope =>
      new Map(
         file.definitions
            .filter((def) => def.kind !== "view")
            .map((def) => [def.name, { file, def }] as const),
      );
   const exportsOf = (file: FileStatements): Scope => {
      const own = ownOf(file);
      if (directly || !file.exports) return own;
      const visible = scopeOf(file);
      const out: Scope = new Map();
      for (const name of file.exports) {
         // Its own first: files that import each other are read in turn, and
         // the one being read holds only its imports so far.
         const found = own.get(name) ?? visible.get(name);
         if (found) out.set(name, found);
      }
      return out;
   };
   const scopeOf = (file: FileStatements): Scope => {
      const read = held.get(file);
      if (read) return read;
      const scope: Scope = new Map();
      held.set(file, scope);
      for (const imported of file.imports) {
         const from = byUrl.get(imported.url);
         if (!from || (directly && imported.unread)) continue;
         const theirs = exportsOf(from);
         for (const [local, remote] of imported.select ??
            [...theirs.keys()].map((name) => [name, name] as const)) {
            const found = theirs.get(remote);
            if (found) scope.set(local, found);
         }
      }
      for (const [name, found] of ownOf(file)) scope.set(name, found);
      return scope;
   };
   return scopeOf;
}

/** One `<connection>.table('<path>')`, `.sql(…)` or `.virtual(…)` a definition names. */
interface SourceRead {
   connection: string;
   method: "table" | "sql" | "virtual";
   /** A `.table()`'s path, when its argument is a plain string. */
   path?: string;
}

/** What a definition's own text names. */
interface References {
   names: Set<string>;
   connections: Set<string>;
   reads: SourceRead[];
   givens: Set<string>;
}

/** Identifier tokens' names in `node`, and the connections it names (`x.table(`, `x.sql(`, `x.virtual(`). */
function referencesOf(file: ParsedFile, node: ParseNode): References {
   const tokens = codeTokens(file, node);
   const names = new Set<string>();
   const connections = new Set<string>();
   const reads: SourceRead[] = [];
   const givens = new Set<string>();
   for (let i = 0; i < tokens.length; i++) {
      const symbol = file.symbol(tokens[i]);
      if (symbol === "GIVEN_REF") {
         givens.add((tokens[i].text ?? "").replace(/^\$/, ""));
         continue;
      }
      if (symbol !== "IDENTIFIER" && symbol !== "BQ_STRING") continue;
      const text = tokens[i].text ?? "";
      const name =
         symbol === "BQ_STRING" ? ParseUtil.parseString(text, "`") : text;
      const next = tokens[i + 1] && file.symbol(tokens[i + 1]);
      const method = tokens[i + 2] && file.symbol(tokens[i + 2]);
      if (
         next === "DOT" &&
         (method === "TABLE" || method === "SQL" || method === "VIRTUAL")
      ) {
         connections.add(name);
         const argument =
            file.symbol(tokens[i + 3] ?? tokens[i]) === "OPAREN"
               ? tokens[i + 4]?.text
               : undefined;
         reads.push({
            connection: name,
            method:
               method === "TABLE"
                  ? "table"
                  : method === "SQL"
                    ? "sql"
                    : "virtual",
            ...(method === "TABLE" &&
            argument !== undefined &&
            /^['"`]/.test(argument)
               ? { path: stringValue(argument) }
               : {}),
         });
         continue;
      }
      names.add(name);
   }
   return { names, connections, reads, givens };
}

/** The name a generated extract query is compiled under (never an author's). */
const EXTRACT_QUERY_NAME = "__publisher_extract_query";

/** The access gates a definition declares on itself: `#(authorize)`, `#(access_filter)`. */
/**
 * The givens a query-shaped source target's own definition reads outside
 * its copied query part (`def.queryNode`): its extension's `where:`, a
 * dimension a `where:` reads, a join's `on`, a second `extend`, wherever.
 * Fails closed: only the bodies of `view:` and `measure:` statements, whose
 * filters narrow no row of the copy, are left out.
 */
function givensOutsideCopiedQuery(
   file: ParsedFile,
   def: Definition,
): Set<string> {
   const out = new Set<string>();
   const query = def.queryNode;
   const from = query?.start?.tokenIndex ?? -1;
   const to = query?.stop?.tokenIndex ?? -1;
   const tokens = codeTokens(file, def.node).filter(
      (t) => t.tokenIndex < from || t.tokenIndex > to,
   );
   let depth = 0;
   /** The depth of the `view:` or `measure:` statement being skipped. */
   let skipping: number | undefined;
   for (const token of tokens) {
      const symbol = file.symbol(token);
      if (symbol === "OCURLY" || symbol === "OPAREN" || symbol === "OBRACK") {
         depth++;
         continue;
      }
      if (symbol === "CCURLY" || symbol === "CPAREN" || symbol === "CBRACK") {
         depth--;
         if (skipping !== undefined && depth < skipping) skipping = undefined;
         continue;
      }
      const text = token.text ?? "";
      if (text.endsWith(":") && (skipping === undefined || depth <= skipping)) {
         skipping = /^(view|measure)\s*:$/i.test(text) ? depth : undefined;
         continue;
      }
      if (skipping !== undefined) continue;
      if (symbol === "GIVEN_REF") out.add(text.replace(/^\$/, ""));
   }
   return out;
}

/** Every parse node under `node`, `node` included. */
function* parseNodesOf(node: ParseNode | undefined): Generator<ParseNode> {
   if (!node) return;
   yield node;
   const children = (node as { children?: unknown[] }).children ?? [];
   for (const child of children) {
      if (child && typeof child === "object" && "start" in child) {
         yield* parseNodesOf(child as ParseNode);
      }
   }
}

/**
 * The names `def` reads as sources: the head of its expression, of each
 * join's source expression (`join_*: a is <expr>`, a parenthesized or
 * extended one included, or `join_*: <here> on …` naming the source
 * itself), of each argument of a `compose(…)`, and of each `.sql()`
 * string's `%{ … }` embed, read from the parse tree. A dimension, a measure or a join's alias is none of these.
 */
function sourceRefNamesOf(
   file: ParsedFile,
   def: Definition,
   /** Leave out what this node holds (a query-shaped source's copied query). */
   outside?: ParseNode,
): Set<string> {
   const out = new Set<string>();
   const from = outside?.start?.tokenIndex ?? -1;
   const to = outside?.stop?.tokenIndex ?? -1;
   const within = (node: ParseNode) => {
      const at = node.start?.tokenIndex ?? -1;
      return outside !== undefined && at >= from && at <= to;
   };
   if (def.head && !outside) out.add(def.head);
   const headsOf = (expr: ParseNode | undefined) => {
      const head = headOf(file, expr).head;
      if (head) out.add(head);
   };
   for (const node of parseNodesOf(def.node)) {
      if (within(node)) continue;
      // A `.sql()` string's `%{ <source> -> … }` embed reads its source.
      if (call(node, "OPEN_CODE")) {
         headsOf(call<ParseNode>(node, "sqExpr"));
         continue;
      }
      if (call(node, "COMPOSE")) {
         for (const argument of callList(node, "sqExpr")) headsOf(argument);
         continue;
      }
      const joinName = call<ParseNode>(node, "joinNameDef");
      if (!joinName || !("isExplore" in node)) continue;
      const is = call<ParseNode>(node, "isExplore");
      if (is) headsOf(call<ParseNode>(is, "sqExpr"));
      else out.add(idName(file, joinName));
   }
   return out;
}

/**
 * Whether `def` stores a table: a `#(materialize)` or `#(rollup)` source, or
 * one a `#@ persist` line annotates; or one whose own fields and views carry
 * one (a `#(rollup)` measure inside `extend`, a `#@ persist` view).
 */
function storesATable(file: ParsedFile, def: Definition): boolean {
   const inner = innerNotesOf(file, def);
   const own = [...def.blockNotes, ...def.notes];
   const persistLine = (notes: readonly (string | { text: string })[]) =>
      notes.some((n) => {
         const text = typeof n === "string" ? n : n.text;
         return sigilLineNames(text, "@", "persist");
      });
   return (
      declaresRoute(own, "materialize") ||
      declaresRoute(own, "rollup") ||
      persistLine(own) ||
      // A `#(materialize)` on a view inside it stores that view's table.
      declaresRoute(inner, "materialize") ||
      declaresRoute(inner, "rollup") ||
      persistLine(inner)
   );
}

/**
 * The notes inside `def`'s own text: its fields' and views', a block note
 * as its opener and body (undented, which reading its route and words
 * does not need).
 */
function innerNotesOf(file: ParsedFile, def: Definition): string[] {
   const inner: string[] = [];
   if (def.node.start && def.node.stop) {
      let block: string | undefined;
      for (
         let i = def.node.start.tokenIndex;
         i <= def.node.stop.tokenIndex;
         i++
      ) {
         const token = file.tokens[i];
         if (!token || (token.channel ?? 0) !== 0) continue;
         const symbol = file.symbol(token);
         const text = token.text ?? "";
         if (symbol === "ANNOTATION") inner.push(text);
         else if (
            symbol === "BLOCK_ANNOTATION_BEGIN" ||
            symbol === "DOC_BLOCK_ANNOTATION_BEGIN"
         ) {
            block = text;
         } else if (symbol === "BLOCK_ANNOTATION_TEXT" && block !== undefined) {
            block += text;
         } else if (symbol === "BLOCK_ANNOTATION_END" && block !== undefined) {
            inner.push(block);
            block = undefined;
         }
      }
   }
   return inner;
}

/** The rollup a field inside `def` declares, as a finding names it. */
function innerRollupOf(file: ParsedFile, def: Definition): string | undefined {
   return declaresRoute(innerNotesOf(file, def), "rollup")
      ? "#(rollup)"
      : undefined;
}

/**
 * The extract target a `<connection>.table(path)` read names, lower case,
 * when it names one: as the bound connection resolves it, the managed
 * catalog's `main` reached as `t`, `main.t`, `<connection>.t` or
 * `<connection>.main.t` (destinationTablePath over `main` alone, so any
 * spelling the binder could answer from a copy matches). The one resolver
 * the scan and the binder share.
 */
export function extractTargetTableOf(
   connection: string,
   path: string,
): string | undefined {
   const placed = destinationTablePath(path, {
      connection,
      destination: "x",
      schemas: new Set(["main"]),
   });
   if (!placed) return undefined;
   const [, schema, table] = placed.split(".");
   return schema.toLowerCase() === "main" ? table.toLowerCase() : undefined;
}

/**
 * Whether `held`, where `connection` read the table `asked`, is an extract's: an address,
 * or the one path by which a save names the target that `asked` names. Where its rows are
 * is the bind's to say, so no place is recorded of it.
 */
export function isPlaceOfExtract(
   connection: string,
   asked: string,
   held: string,
): boolean {
   if (namesExtractAddress(held)) return true;
   const target = extractTargetTableOf(connection, asked);
   return target !== undefined && held === savedTargetPath(target);
}

/** `source` as a caller-dependent read names it: gated by a `kind` gate. */
export function gatedWhat(source: string, kind: string): string {
   return `${source}, which is protected by an #(${kind}) gate (its own, a joined source's, or inherited from a source it derives from)`;
}

/** `extract-caller-dependent`'s message for `q`, which reads `what`. */
export function callerDependentMessage(q: string, what: string): string {
   return `${q} reads ${what}, so its rows depend on the caller: put the gate or the given on ${q}'s source, in its extension, or on a source built on ${q}, outside the copied query part`;
}

function gateKindsOf(file: ParsedFile, def: Definition): string[] {
   return gateRoutesOf(file, def.blockNotes, def.notes);
}

/**
 * The access-gate routes `notes` carry, as Malloy routes them: every
 * spelling Publisher enforces (`#(…)`, `#[…]`, `#<…>`, `#{…}`, a `#|(…)…|#`
 * block, and their `##` model-level forms), never a text match.
 */
function gateRoutesOf(
   file: ParsedFile,
   blockNotes: { text: string; line: number }[],
   notes: { text: string; line: number }[],
): string[] {
   const note = (n: { text: string; line: number }) => ({
      text: n.text,
      at: {
         url: file.url,
         range: {
            start: { line: n.line, character: 0 },
            end: { line: n.line, character: 0 },
         },
      },
   });
   const annotations = new Annotations({
      blockNotes: blockNotes.map(note),
      notes: notes.map(note),
   } as unknown as ConstructorParameters<typeof Annotations>[0]);
   return CANONICAL_AUTHORIZE_ROUTES.filter(
      (route) => annotations.forRoute(route).length > 0,
   );
}

/**
 * The `compare=` each output field of `node` (an extract query's own text)
 * declares in its `#(column)` notes, read from the notes before the field
 * and, for each field its statement names, the notes before the statement
 * (`#(column) compare="exact"` before `select: name`), as Malloy attaches
 * them. Only a field whose every `#(column)` note reads cleanly declares
 * one. A note that does not (it does not parse, sets another key or another
 * value) is returned as a finding, at its own 0-based line, with the
 * `#(column)` check's code and wording (service/core/annotations/column_note.ts): the
 * package's annotation walk reads the rewritten model, which no longer holds
 * an extract query's body, so it never sees these notes.
 */
function compareDeclarations(
   file: ParsedFile,
   node: ParseNode,
): {
   declared: { field: string; compare: string }[];
   findings: { line: number; finding: AnnotationFinding }[];
} {
   const out: { field: string; compare: string }[] = [];
   if (!node.start || !node.stop) return { declared: out, findings: [] };
   const findings = malformedColumnNotes(file, node);
   let pending: Note[] = [];
   // A field statement's notes, and the depth its fields are named at.
   let block: Note[] = [];
   let blockDepth = -1;
   let expectField = false;
   let curly = 0;
   let paren = 0;
   for (let i = node.start.tokenIndex; i <= node.stop.tokenIndex; i++) {
      const token = file.tokens[i];
      if (!token || (token.channel ?? 0) !== 0) continue;
      const symbol = file.symbol(token);
      if (symbol === "ANNOTATION") {
         pending.push({ text: token.text ?? "", line: token.line - 1 });
         continue;
      }
      if (NOTE_TOKENS.has(symbol)) continue;
      const notes = pending;
      pending = [];
      if (symbol === "OCURLY") curly++;
      else if (symbol === "CCURLY") curly--;
      else if (symbol === "OPAREN") paren++;
      else if (symbol === "CPAREN") paren--;
      const atBlock = curly === blockDepth && paren === 0;
      if (FIELD_STATEMENTS.has(symbol)) {
         block = notes;
         blockDepth = curly;
         expectField = true;
         continue;
      }
      if (symbol === "COMMA" && atBlock) {
         expectField = true;
         continue;
      }
      if (
         curly < blockDepth ||
         (atBlock &&
            (symbol === "SEMI" ||
               (/^[A-Z_]+$/.test(symbol) && (token.text ?? "").endsWith(":"))))
      ) {
         block = [];
         blockDepth = -1;
         expectField = false;
      }
      if (symbol !== "IDENTIFIER" && symbol !== "BQ_STRING") {
         if (atBlock) expectField = false;
         continue;
      }
      const field = expectField && atBlock;
      expectField = false;
      const columnNotes = [...(field ? block : []), ...notes].filter(
         (n) => routeOfNote(n.text) === "column",
      );
      const read = columnNotes.map((n) => readColumnNote(n.text));
      if (read.length === 0 || read.some((r) => r.findings.length > 0)) {
         continue;
      }
      const compare = read.findLast((r) => r.compare !== undefined)?.compare;
      if (compare === undefined) continue;
      const text = token.text ?? "";
      out.push({
         field:
            symbol === "BQ_STRING" ? ParseUtil.parseString(text, "`") : text,
         compare,
      });
   }
   return { declared: out, findings };
}

/**
 * Each `#(column)` note in `node` that does not read cleanly, line or block
 * form, wherever it sits (before a field, a field statement, or a `select:
 * *`), once each, at its 0-based line: the findings the `#(column)` check
 * would report.
 */
function malformedColumnNotes(
   file: ParsedFile,
   node: ParseNode,
): { line: number; finding: AnnotationFinding }[] {
   const out: { line: number; finding: AnnotationFinding }[] = [];
   for (let i = node.start!.tokenIndex; i <= node.stop!.tokenIndex; i++) {
      const token = file.tokens[i];
      if (!token) continue;
      const symbol = file.symbol(token);
      let text: string;
      if (symbol === "ANNOTATION") {
         text = token.text ?? "";
      } else if (symbol === "BLOCK_ANNOTATION_BEGIN") {
         const body: string[] = [];
         let j = i + 1;
         for (; j <= node.stop!.tokenIndex; j++) {
            const next = file.tokens[j];
            if (!next) continue;
            const kind = file.symbol(next);
            if (kind === "BLOCK_ANNOTATION_TEXT") body.push(next.text ?? "");
            else break;
         }
         text = ((token.text ?? "") + dedentBlockLines(body))
            .replace(/\r?\n$/, "")
            .replace(/\r\n/g, "\n");
         i = j - 1;
      } else {
         continue;
      }
      if (routeOfNote(text.trimStart()) !== "column") continue;
      for (const finding of readColumnNote(text).findings) {
         out.push({ line: token.line - 1, finding });
      }
   }
   return out;
}

/** A note before a field or field statement: its text and 0-based line. */
interface Note {
   text: string;
   line: number;
}

/** The query statements whose fields take the statement's notes. */
const FIELD_STATEMENTS = new Set([
   "GROUP_BY",
   "AGGREGATE",
   "SELECT",
   "NEST",
   "CALCULATE",
   "PROJECT",
]);

/** One target of a `#(extract)`: what it is, and the expression its query is. */
interface TargetOf {
   kind: "query" | "view" | "source";
   /** The name its messages give it: `q`, `s.v` or `s`. */
   display: string;
   /** The query's expression, as text an extract compiles (`q`'s own, `s -> v`, `s`'s arrow). */
   expression: string;
   /** The nodes whose references and text the extract reads. */
   reads: ParseNode[];
   /** The node its `#(column)` declarations are read from. */
   outputs: ParseNode;
   sourceName?: string;
   viewName?: string;
}

/** What `def` extracts when it carries `#(extract)`, or why it cannot. */
function targetOf(
   file: ParsedFile,
   def: Definition,
): TargetOf | { notQuery: true } {
   if (def.kind === "query") {
      return {
         kind: "query",
         display: def.name,
         expression: canonicalText(file, def.node),
         reads: [def.node],
         outputs: def.node,
      };
   }
   if (def.kind === "view") {
      return {
         kind: "view",
         display: `${def.parent}.${def.name}`,
         expression: `${identifier(def.parent!)} -> ${identifier(def.name)}`,
         reads: [],
         outputs: def.node,
         sourceName: def.parent!,
         viewName: def.name,
      };
   }
   if (!def.queryNode) return { notQuery: true };
   return {
      kind: "source",
      display: def.name,
      expression: canonicalText(file, def.queryNode),
      reads: [def.queryNode],
      outputs: def.queryNode,
      sourceName: def.name,
   };
}

/** The prefix of every name a compile generates for an extract; no author's definition may use it. */
export const GENERATED_PREFIX = "__publisher_extract";

/** Whether `name` is one the extracts compile generates, in any case. */
export function isGeneratedExtractName(name: string | undefined): boolean {
   return !!name && name.toLowerCase().startsWith(GENERATED_PREFIX);
}

/**
 * The named query a view target's calls are re-rooted on, defined after its
 * source's statement over its target's table, and never written to disk
 * (extract_reroot_query.ts). Unique per target: a package declares one
 * extract per `<connection>.<name>` (extract-target-duplicate), and both
 * are identifiers (extract-into-invalid).
 */
function generatedQueryName(declared: {
   connection: string;
   target: string;
}): string {
   return `${GENERATED_PREFIX}__${declared.connection.toLowerCase()}__${declared.target.toLowerCase()}`;
}

/**
 * `text` (a diagnostic) with every generated query `scan`'s view targets
 * are re-rooted on named as its author names the view, `<source>.<view>`:
 * no diagnostic names a query no author wrote. Identity when none
 * appears.
 */
export function withGeneratedNamesMapped(
   scan: Pick<ExtractScan, "declarations">,
   text: string,
): string {
   return withViewsNamed(viewsReRooted(scan), text);
}

/** A generated query, and the view its author wrote, `<source>.<view>`. */
export interface ReRootedView {
   generated: string;
   view: string;
}

export function viewsReRooted({
   declarations,
}: Pick<ExtractScan, "declarations">): ReRootedView[] {
   return declarations.flatMap(({ generatedQuery, sourceName, viewName }) =>
      generatedQuery && sourceName && viewName
         ? [{ generated: generatedQuery, view: `${sourceName}.${viewName}` }]
         : [],
   );
}

/** `text` with each generated query of `views` named as its author names the view. */
export function withViewsNamed(
   views: readonly ReRootedView[],
   text: string,
): string {
   if (!text.includes(GENERATED_PREFIX)) return text;
   let out = text;
   for (const { generated, view } of views.toSorted(
      (a, b) => b.generated.length - a.generated.length,
   )) {
      const name = generated.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      // A replacer function, so a name holding `$&` or `$1` is written as is.
      out = out.replace(
         new RegExp(`\`?(?<![A-Za-z0-9_])${name}(?![A-Za-z0-9_])\`?`, "g"),
         () => view,
      );
   }
   return out;
}

/**
 * Whether `def` derives from `target` (a source): its expression's head, or
 * its head's head, and on, names `target` in its file's scope. A view of a
 * source derived from it is its source's.
 */
function derivesFrom(
   def: Definition,
   file: FileStatements,
   target: Definition | undefined,
   scopeOf: (file: FileStatements) => Scope,
): boolean {
   if (!target) return false;
   let at: { file: FileStatements; def: Definition } | undefined = {
      file,
      def,
   };
   for (let depth = 0; at && depth < 64; depth++) {
      if (at.def.kind === "view") {
         at = scopeOf(at.file).get(at.def.parent!);
         continue;
      }
      if (!at.def.head) return false;
      at = scopeOf(at.file).get(at.def.head);
      if (at?.def === target) return true;
   }
   return false;
}

/**
 * {@link ExtractDeclaration.reroot} for `def`: its expression (a named
 * query's) or its query (a query-shaped source's, before any `extend`),
 * replaced by its target's table; for a view, a named query over its
 * target's table added at the file's end, which its calls are re-rooted on.
 * The replacement keeps the replaced text's line breaks, so every line after
 * it keeps its number.
 */
/** What a re-root's marker compares to itself: this prefix, a space, and the target. */
export const REROOT_MARKER_PREFIX = "publisher-extract-reroot";

/**
 * The `where:` that marks a re-root's projection stage, the stage a call of
 * target `<connection>.<target>` reads its copy through: a comparison of
 * one string with itself, always true, which a refinement (`+ { … }`)
 * merges into along with its own filters, through any alias, and which a
 * later stage (`-> { … }`) does not carry. The query checks find the stage
 * by it (extract_query_checks.ts).
 */
export function rerootMarker(declared: {
   connection: string;
   target: string;
}): string {
   const marker = stringLiteral(
      `${REROOT_MARKER_PREFIX} ${declared.connection}.${declared.target}`,
   );
   return `where: ${marker} = ${marker}`;
}

function rerootOf(
   file: ParsedFile,
   def: Definition,
   target: TargetOf,
   declared: { connection: string; target: string },
   /** A view target's source. */
   source?: Definition,
): Pick<ExtractDeclaration, "reroot"> {
   // malloy-text: the declaration's own connection and target, each an identifier (extract-into-invalid)
   const table = `${declared.connection}.table('${declared.target}')`;
   if (target.kind === "view") {
      // After the source's statement, on its last line: every line keeps
      // its number, and every later definition can call it.
      if (source?.statementEnd === undefined) return {};
      const at = source.statementEnd;
      return {
         reroot: {
            start: at,
            end: at,
            text: ` query: ${identifier(generatedQueryName(declared))} is ${table} -> { select: *; ${rerootMarker(declared)} }`,
         },
      };
   }
   const node =
      target.kind === "query"
         ? call<ParseNode>(def.node, "sqExpr")
         : def.queryNode;
   if (!node?.start || !node.stop) return {};
   const start = file.at(node.start.start);
   const end = file.at(node.stop.stop + 1);
   const breaks = "\n".repeat(
      (file.text.slice(start, end).match(/\n/g) ?? []).length,
   );
   return {
      reroot: {
         start,
         end,
         text: `${target.kind === "query" ? `${table} -> { select: *; ${rerootMarker(declared)} }` : table}${breaks}`,
      },
   };
}

/**
 * `def`'s canonical text with the part `upstream`, its extract, copies
 * read from that copy: a named query's expression, or a query-shaped
 * source's query part (its extension kept). Undefined when the parse does
 * not place the part.
 */
function rerootedText(
   file: ParsedFile,
   def: Definition,
   upstream: ExtractDeclaration,
): string | undefined {
   // malloy-text: the upstream's own connection and target, each an identifier (extract-into-invalid)
   const table = `${upstream.connection}.table('${upstream.target}')`;
   const part =
      upstream.targetKind === "source"
         ? def.queryNode
         : call<ParseNode>(def.node, "sqExpr");
   if (!part?.start || !part.stop) return undefined;
   const from = part.start.tokenIndex;
   const to = part.stop.tokenIndex;
   if (!def.node.start || !def.node.stop) return undefined;
   const out: string[] = [];
   let placed = false;
   for (let i = def.node.start.tokenIndex; i <= def.node.stop.tokenIndex; i++) {
      const t = file.tokens[i];
      if (!t || (t.channel ?? 0) !== 0 || NOTE_TOKENS.has(file.symbol(t))) {
         continue;
      }
      if (i < from || i > to) {
         out.push(t.text ?? "");
      } else if (!placed) {
         out.push(
            upstream.targetKind === "source"
               ? table
               : `${table} -> { select: * }`,
         );
         placed = true;
      }
   }
   return placed ? out.join(" ") : undefined;
}

/** One ancestor's place in a declaration's compile text, for a chain's re-root. */
interface ChainEntry {
   index: number;
   file: ParsedFile;
   statements: FileStatements;
   def: Definition;
   /** The connections its own definition names. */
   connections: string[];
}

/** `extract-refined`'s message for an upstream whose copied part the parse does not place. */
function unplacedMessage(
   d: ExtractDeclaration,
   upstream: ExtractDeclaration,
): string {
   return `${d.queryName} reads ${upstream.queryName}, an extract's target, whose copied part cannot be placed in its text, so it would read ${upstream.queryName} from its origin: read the extract through ${upstream.connection}.table('${upstream.target}')`;
}

/**
 * What a definition's text reaches by name, transitively: the one notion of
 * ancestry an extract's address and a stored table's text address share
 * ({@link walkAncestry}).
 */
interface Ancestry {
   /** Each ancestor, by file and name. */
   ancestors: Map<string, ExtractAncestor>;
   /**
    * Each ancestor's definition (`<kind>: <canonical text>`), after those it
    * reads, and each selective import's rename (`<kind>: a is b`) as the
    * reader spells it.
    */
   ordered: string[];
   /** Each ancestor's entry in `ordered`, by its definition. */
   entryOf: Map<string, ChainEntry>;
   /** The compiler flags of every file an ancestor is declared in. */
   flags: Set<string>;
   /** The connections, reads and givens the ancestors name. */
   connections: Set<string>;
   reads: SourceRead[];
   givens: Set<string>;
   /** Each given an ancestor reads, with the file that reads it: where its name resolves. */
   givenReads: { name: string; from: FileStatements }[];
   /** The access gates the ancestors carry. */
   gated: { source: string; kind: string }[];
}

function newAncestry(
   connections: Set<string>,
   reads: SourceRead[],
   givens: Set<string>,
   flags: Iterable<string>,
): Ancestry {
   return {
      ancestors: new Map(),
      ordered: [],
      entryOf: new Map(),
      flags: new Set(flags),
      connections,
      reads,
      givens,
      givenReads: [],
      gated: [],
   };
}

/**
 * What {@link walkAncestry} reads of one package's files, each read once:
 * the same whichever definition is walked from, so every walk over the same
 * files shares one. Its answers are shared: never change one.
 */
interface AncestryFiles {
   scope(file: FileStatements): Scope;
   /** {@link namesReadBy}, or `names` alone for an extract. */
   namesRead(names: Iterable<string>, from: FileStatements): Iterable<string>;
   references(file: ParsedFile, def: Definition): References;
   /** {@link sourceRefNamesOf}, a view's own source included. */
   sourceNames(file: ParsedFile, def: Definition): ReadonlySet<string>;
   text(file: ParsedFile, def: Definition): string;
}

function ancestryFilesOf(
   byUrl: StatementsByUrl,
   forExtracts = false,
): AncestryFiles {
   const once = <K, A extends unknown[], V>(
      keyOf: (...args: A) => K,
      read: (...args: A) => V,
   ) => {
      const held = new Map<K, V>();
      return (...args: A): V => {
         const key = keyOf(...args);
         if (!held.has(key)) held.set(key, read(...args));
         return held.get(key) as V;
      };
   };
   const defOf = (_file: ParsedFile, def: Definition) => def;
   const scope = scopesOf(byUrl, forExtracts);
   return {
      scope,
      namesRead: (names, from) =>
         forExtracts ? names : namesReadBy(names, from, scope),
      references: once(defOf, (file, def) => referencesOf(file, def.node)),
      sourceNames: once(defOf, (file, def) => {
         const names = sourceRefNamesOf(file, def);
         return def.parent ? names.add(def.parent) : names;
      }),
      text: once(defOf, (file, def) => canonicalText(file, def.node)),
   };
}

/**
 * `names`, and each source a query among them reads by a name `from` binds
 * to another definition: Malloy keeps a `query:`'s source as a name, and
 * finds it in the file that reads the query. So `from`'s own is read.
 */
function* namesReadBy(
   names: Iterable<string>,
   from: FileStatements,
   scopeOf: (file: FileStatements) => Scope,
): Iterable<string> {
   const visible = scopeOf(from);
   for (const name of names) {
      yield name;
      const seen = new Set<Definition>();
      let read = visible.get(name);
      while (read?.def.kind === "query" && !seen.has(read.def)) {
         seen.add(read.def);
         const { head } = read.def;
         if (head === undefined) break;
         const next = scopeOf(read.file).get(head);
         // A query over a query holds that one's source.
         if (next?.def.kind !== "query") {
            const own = visible.get(head);
            if (own && own.def !== next?.def) yield head;
         }
         read = next;
      }
   }
}

/**
 * Add to `walk` each definition `names` reaches from `from`, transitively,
 * through the file's own statements and its imports (a selective import's
 * rename included); `self`, the definition being walked from, is never its
 * own ancestor.
 */
function walkAncestry(
   walk: Ancestry,
   names: Iterable<string>,
   from: FileStatements,
   files: AncestryFiles,
   self: Definition,
): void {
   const visible = files.scope(from);
   for (const name of files.namesRead(names, from)) {
      const found = visible.get(name);
      if (!found || found.def === self) continue;
      const id = `${found.file.file.modelPath}\u0000${found.def.name}`;
      if (!walk.ancestors.has(id)) {
         const text = files.text(found.file.file, found.def);
         walk.ancestors.set(id, {
            name: found.def.name,
            modelPath: found.file.file.modelPath,
            text,
         });
         for (const flag of found.file.flags) walk.flags.add(flag);
         for (const kind of [
            ...gateKindsOf(found.file.file, found.def),
            ...found.file.modelGates,
         ]) {
            walk.gated.push({ source: found.def.name, kind });
         }
         const refs = files.references(found.file.file, found.def);
         for (const c of refs.connections) walk.connections.add(c);
         for (const g of refs.givens) {
            walk.givens.add(g);
            walk.givenReads.push({ name: g, from: found.file });
         }
         walk.reads.push(...refs.reads);
         walkAncestry(walk, refs.names, found.file, files, self);
         walk.entryOf.set(id, {
            index: walk.ordered.length,
            file: found.file.file,
            statements: found.file,
            def: found.def,
            connections: [...refs.connections],
         });
         walk.ordered.push(`${found.def.kind}: ${text}`);
      }
      // A selective import's rename, as the reader spells it.
      if (name !== found.def.name) {
         const alias = `${found.def.kind}: ${identifier(name)} is ${identifier(found.def.name)}`;
         if (!walk.ordered.includes(alias)) walk.ordered.push(alias);
      }
   }
}

function declarationsOf(
   files: FileStatements[],
   packageWindow: string | undefined,
): ExtractScan {
   const byUrl = new Map(files.map((f) => [f.file.url, f]));
   const ancestryFiles = ancestryFilesOf(byUrl, true);
   const scopeOf = ancestryFiles.scope;
   const findings: ExtractFinding[] = [];
   const declarations: ExtractDeclaration[] = [];
   /** A view's source definition, from the definitions the view's file declares. */
   const sourceOf = (view: Definition): Definition | undefined => {
      for (const f of files) {
         const i = f.definitions.indexOf(view);
         if (i < 0) continue;
         // A view follows its source in its file's definitions.
         for (let k = i - 1; k >= 0; k--) {
            const d = f.definitions[k];
            if (d.kind === "source" && d.name === view.parent) return d;
         }
      }
      return undefined;
   };
   // No author's definition may take a generated name.
   for (const file of files) {
      for (const def of file.definitions) {
         if (!isGeneratedExtractName(def.name)) continue;
         findings.push({
            code: "extract-invalid",
            modelPath: file.file.modelPath,
            line: (def.node.start?.line ?? 1) - 1,
            message: `${def.name} begins with ${GENERATED_PREFIX}, a prefix the extracts compile reserves for its own names: rename it`,
         });
      }
   }
   /** What each declaration's query and ancestors read. */
   const readsOf = new Map<ExtractDeclaration, SourceRead[]>();
   /** Each declaration's compile text, in parts: what a chained upstream re-roots. */
   const compiledOf = new Map<
      ExtractDeclaration,
      {
         flags: string[];
         ordered: string[];
         entryOf: Map<string, ChainEntry>;
         /** The declaring file, whose scope its query's names resolve in. */
         statements: FileStatements;
         /** The connections its own query names. */
         ownConnections: string[];
      }
   >();
   /**
    * Why a target's extension filters its rows per caller through a source
    * it reads there (a join, a compose argument): a given that source, or
    * any it reads in turn, reads anywhere. Fails closed.
    */
   const joinedGivenOf = (
      names: Iterable<string>,
      from: FileStatements,
      seen: Set<string>,
      target: string,
   ): string | undefined => {
      const visible = scopeOf(from);
      for (const name of names) {
         const found = visible.get(name);
         if (!found) continue;
         const id = `${found.file.file.modelPath}\u0000${found.def.name}`;
         if (seen.has(id)) continue;
         seen.add(id);
         const refs = referencesOf(found.file.file, found.def.node);
         if (refs.givens.size > 0) {
            return `the given $${[...refs.givens].sort()[0]}, which ${found.def.name} reads, read in ${target}'s extension (any given a source its extension reads reads counts)`;
         }
         // Its own source references (its head, joins, compose arguments,
         // .sql() embeds), never a field that shares a source's name.
         const deeper = joinedGivenOf(
            sourceRefNamesOf(found.file.file, found.def),
            found.file,
            seen,
            target,
         );
         if (deeper) return deeper;
      }
      return undefined;
   };
   /**
    * Why each declaration's rows depend on the caller, as a downstream
    * extract reading its target through `.table()` sees them: its copied
    * query's reason, else its target source's own gates and its extension's
    * givens, which apply per caller over the copy the downstream would copy
    * for no caller.
    */
   const callerWhatOf = new Map<ExtractDeclaration, string>();

   for (const file of files) {
      for (const def of file.definitions) {
         const read = extractTag(file.file, def);
         if (!read) continue;
         const line = (def.node.start?.line ?? 1) - 1;
         const finding = (
            code: string,
            message: string,
            into?: ExtractFinding["into"],
         ) =>
            findings.push({
               code,
               modelPath: file.file.modelPath,
               message,
               line,
               ...(into ? { into } : {}),
            });
         /** A finding on the declaration about `message`, at its definition. */
         const declarationFinding = (
            code: string,
            q: string,
            message: string,
            /** The parsed `into=` target, once it has parsed. */
            into?: ExtractFinding["into"],
         ) => finding(code, `#(extract) on ${q}: ${message}`, into);
         // A rollup inside an extract's target.
         const stored = read.stored ?? innerRollupOf(file.file, def);
         if (stored) {
            finding(
               "extract-and-stored",
               `${def.kind === "view" ? `${def.parent}.${def.name}` : def.name} declares both #(extract) and ${stored}: an extract is a copy that replaces its origin, and ${stored} stores a table in the source's own database, so keep one`,
            );
            continue;
         }
         const target = targetOf(file.file, def);
         if ("notQuery" in target) {
            declarationFinding(
               "extract-not-query",
               `source ${def.name}`,
               `an extract annotates a query-shaped target (a named query, a view, or a source written as a query, as source: ${def.name} is … -> { select: … }), never a table-shaped source`,
            );
            continue;
         }
         const q = target.display;
         const before = findings.length;
         for (const problem of read.problems) {
            findings.push({
               code: "extract-unparseable",
               modelPath: file.file.modelPath,
               line: problem.line ?? line,
               message: `#(extract) on ${q}: the payload does not parse (${problem.message}), so none of its keys can be read: fix its syntax, as #(extract) into="credible.orders"`,
            });
         }
         // A payload that does not parse has no keys to check.
         if (read.problems.length > 0) continue;
         const declared = readDeclaration(read.tag, (code, message) => {
            // A typed `query_metadata` value on a hand-written extract: at
            // its `#(extract)` note's line, with the value to write, as on
            // `#(materialize)` (old_key_forms.ts). A rewritten `storage=`
            // declaration has no such note, so it keeps its own placement.
            const typed =
               code === QUERY_METADATA_INVALID_CODE
                  ? typedQueryMetadataForm(def, message)
                  : undefined;
            if (!typed) {
               declarationFinding(code, q, message);
               return;
            }
            findings.push({
               code,
               modelPath: file.file.modelPath,
               line: typed.line,
               message: `#(extract) on ${q}: ${message}; ${typed.rewrite}`,
            });
         });
         if (!declared || findings.length > before) continue;
         // The window: the tag's, else the package default
         // (docs/freshness.md, §3.1). A package value that is not a window
         // fails the load in publisher.json; an extract reads it as unset.
         const window =
            declared.freshnessWindow ??
            (packageWindow !== undefined &&
            freshnessWindowSeconds(packageWindow) !== undefined
               ? packageWindow
               : undefined);
         const maxBelowWindow =
            declared.freshnessMax !== undefined &&
            window !== undefined &&
            freshnessWindowSeconds(declared.freshnessMax)! <
               freshnessWindowSeconds(window)!;
         if (maxBelowWindow && declared.freshnessWindow === undefined) {
            // Under the package default, the freshness check's own code
            // (`freshness-max-below-window`), as a stored table's.
            declarationFinding(
               "freshness-max-below-window",
               q,
               extractMaxBelowPackageWindowMessage(
                  declared.freshnessMax!,
                  window!,
               ),
               { connection: declared.connection, table: declared.target },
            );
            continue;
         } else if (maxBelowWindow) {
            declarationFinding(
               "extract-invalid",
               q,
               `freshness.max= is shorter than its freshness window (${window}): an extract would fail before it is ever stale`,
               { connection: declared.connection, table: declared.target },
            );
            continue;
         }
         const exactCompare: string[] = [];
         const compares = compareDeclarations(file.file, target.outputs);
         for (const c of compares.declared) {
            if (c.compare === COLUMN_COMPARE_VALUE) {
               if (!exactCompare.includes(c.field)) exactCompare.push(c.field);
            }
         }
         // A malformed #(column) note on an output fails the load, as one
         // on a dimension does, with the #(column) check's code.
         for (const { line: at, finding: f } of compares.findings) {
            findings.push({
               code: f.code,
               modelPath: file.file.modelPath,
               line: at,
               message: `#(extract) on ${q}: ${f.message}${f.rewrite ? `; ${f.rewrite}` : ""}`,
            });
         }
         if (findings.length > before) continue;
         const own = target.reads.map((n) => referencesOf(file.file, n));
         const connections = new Set(own.flatMap((r) => [...r.connections]));
         const reads: SourceRead[] = own.flatMap((r) => r.reads);
         const givens = new Set(own.flatMap((r) => [...r.givens]));
         const walk = newAncestry(connections, reads, givens, file.flags);
         const { ancestors, ordered, entryOf, flags, gated } = walk;
         const visit = (names: Iterable<string>, from: FileStatements) =>
            walkAncestry(walk, names, from, ancestryFiles, def);
         // A view's query reads its source; a source's, its own query. Only
         // what the copied query reads decides: a query-shaped source
         // target's own gates, and its extension's, are enforced at query
         // time over the copy (gates apply to entry points only).
         if (target.kind === "view") visit([target.sourceName!], file);
         for (const r of own) visit(r.names, file);
         const queryText =
            target.kind === "query"
               ? target.expression
               : `${EXTRACT_QUERY_NAME} is ${target.expression}`;
         const callerDependent = givens.size
            ? `the given $${[...givens].sort()[0]}`
            : gated.length
              ? gatedWhat(gated[0].source, gated[0].kind)
              : undefined;
         // A query-shaped source target's own gates and its extension's
         // givens: enforced per caller over its copy, so never its refusal,
         // but a downstream extract that copies its copy reads them.
         let perCaller: string | undefined;
         if (target.kind === "source") {
            const kinds = [...gateKindsOf(file.file, def), ...file.modelGates];
            // Any given its definition reads outside the copied query part,
            // but in a view's or a measure's body: fails closed.
            const extensionGivens = [
               ...givensOutsideCopiedQuery(file.file, def),
            ].sort();
            const countsAll = `any given ${def.name}'s definition reads outside its copied query part counts, a dimension no where: reads included, but in a view or a measure`;
            perCaller = kinds.length
               ? gatedWhat(def.name, kinds[0])
               : extensionGivens.length
                 ? `the given $${extensionGivens[0]}, which ${def.name}'s definition reads (${countsAll})`
                 : joinedGivenOf(
                      sourceRefNamesOf(file.file, def, def.queryNode),
                      file,
                      new Set([`${file.file.modelPath}\u0000${def.name}`]),
                      def.name,
                   );
         }
         const declaration: ExtractDeclaration = {
            modelPath: file.file.modelPath,
            queryName: q,
            targetKind: target.kind,
            ...(target.sourceName ? { sourceName: target.sourceName } : {}),
            ...(target.viewName ? { viewName: target.viewName } : {}),
            ...declared,
            ...(window !== undefined ? { freshnessWindow: window } : {}),
            ...(declared.freshnessMax !== undefined &&
            declared.freshnessWindow === undefined
               ? {
                    packageWindowMax: {
                       subject: `#(extract) on ${q}`,
                       max: declared.freshnessMax,
                    },
                 }
               : {}),
            exactCompare,
            queryText,
            compileQueryName:
               target.kind === "query" ? def.name : EXTRACT_QUERY_NAME,
            compileText: [
               // malloy-text: the author's own flags and definitions, re-emitted token for token
               ...flags,
               // malloy-text: the author's own definitions, re-emitted token for token
               ...ordered,
               // malloy-text: the author's own definition, re-emitted token for token
               `query: ${queryText}`,
            ].join("\n"),
            compileQuery: `query: ${queryText}`,
            ancestors: [...ancestors.values()].sort((a, b) =>
               a.name === b.name
                  ? a.modelPath < b.modelPath
                     ? -1
                     : 1
                  : a.name < b.name
                    ? -1
                    : 1,
            ),
            readsConnections: [...connections].sort(),
            ...(callerDependent
               ? { callerDependent: callerDependentMessage(q, callerDependent) }
               : {}),
            at: { url: file.file.url, line },
            ...rerootOf(file.file, def, target, declared, sourceOf(def)),
            ...(target.kind === "view"
               ? {
                    generatedQuery: generatedQueryName(declared),
                    ...(sourceOf(def)?.nameAt
                       ? {
                            sourceAt: {
                               url: file.file.url,
                               ...sourceOf(def)!.nameAt!,
                            },
                         }
                       : {}),
                    ...(def.nameAt
                       ? { viewAt: { url: file.file.url, ...def.nameAt } }
                       : {}),
                 }
               : {}),
         };
         declarations.push(declaration);
         readsOf.set(declaration, reads);
         compiledOf.set(declaration, {
            flags: [...flags],
            ordered,
            entryOf,
            statements: file,
            ownConnections: own.flatMap((r) => [...r.connections]),
         });
         const what = callerDependent ?? perCaller;
         if (what) callerWhatOf.set(declaration, what);
      }
   }

   // An extract's name covers the tables it reads: each `.table()` must name
   // its table in full for its connection's dialect, which the binding checks
   // (extract-table-unqualified). A `.sql()` origin is read by its SQL text,
   // which the address hashes. A connection the package extracts into is
   // bound, and places a bare name in its catalog's main itself; an extract
   // reads it only as a chain, through another extract's target.
   const bound = new Set(declarations.map((d) => d.connection));
   for (const [d, reads] of readsOf) {
      d.tableReads = reads.filter(
         (r) => r.method === "table" && !bound.has(r.connection),
      );
      const unchained = reads.find((r) => {
         if (!bound.has(r.connection)) return false;
         if (r.method !== "table") return true;
         const named = extractTargetTableOf(r.connection, r.path ?? "");
         return !declarations.some(
            (u) =>
               u.connection === r.connection &&
               u.target.toLowerCase() === named,
         );
      });
      if (unchained) {
         d.unchainedRead = {
            connection: unchained.connection,
            // malloy-text: a refusal's message, naming the read as its author wrote it
            shown:
               unchained.method === "table"
                  ? `${unchained.connection}.table('${unchained.path ?? ""}')`
                  : `${unchained.connection}.${unchained.method}(…)`,
         };
      }
   }

   // A stored table over an extract's reader (a #(materialize), a rollup, a
   // #@ persist source that builds on, derives from or joins a definition
   // reading an extract's target): an extract's refresh would not rebuild
   // it, so it is refused alone (extract_reader_stored), decided from the
   // text, before anything reads a catalog.
   const readerStored: ExtractReaderStored[] = [];
   const targetOfDef = new Map<string, ExtractDeclaration>();
   for (const d of declarations) {
      if (d.targetKind === "view") continue;
      targetOfDef.set(`${d.modelPath}\u0000${d.queryName}`, d);
   }

   // An extract that reads another extract's target by name (a named query,
   // a query-shaped source, a source built on one) is chained, as through
   // .table(): its compile reads the upstream's copy, never the upstream's
   // query from its origin. Each such ancestor's text is re-rooted on its
   // copy (its extension kept), which the binding then names by address.
   /** The extracts whose copies each declaration reads by name. */
   const copiedBy = new Map<ExtractDeclaration, ExtractDeclaration[]>();
   /** A view target's source definition, in the view target's own file. */
   const viewSourceOf = (u: ExtractDeclaration): Definition | undefined =>
      files
         .find((f) => f.file.modelPath === u.modelPath)
         ?.definitions.find(
            (x) => x.kind === "source" && x.name === u.sourceName,
         );
   for (const d of declarations) {
      const compiled = compiledOf.get(d)!;
      const lines = [...compiled.ordered];
      let chained = false;
      let unplaced: ExtractDeclaration | undefined;
      /** The connections of the copies it reads, as a .table() chain names them. */
      const copiedFrom = new Set<string>();
      const copied: ExtractDeclaration[] = [];
      copiedBy.set(d, copied);
      for (const [id, entry] of compiled.entryOf) {
         const upstream = targetOfDef.get(id);
         if (!upstream || upstream === d) continue;
         const text = rerootedText(entry.file, entry.def, upstream);
         // Never compiled from the upstream's origin: refused instead.
         if (text === undefined) {
            unplaced = upstream;
            break;
         }
         lines[entry.index] = `${entry.def.kind}: ${text}`;
         copiedFrom.add(upstream.connection);
         copied.push(upstream);
         chained = true;
      }
      if (unplaced) {
         findings.push({
            code: "extract-refined",
            modelPath: d.modelPath,
            line: d.at.line,
            message: unplacedMessage(d, unplaced),
         });
         continue;
      }
      // A view target, called by name (`s -> v`) where `s` resolves, in the
      // calling file's scope, to the view target's own source, reads its
      // copy through the query its readers are re-rooted on.
      // malloy-text: the author's own definition, re-emitted token for token
      let query = `query: ${d.queryText}`;
      const generated: string[] = [];
      for (const u of declarations) {
         if (u === d || u.targetKind !== "view" || !u.generatedQuery) continue;
         const sourceDef = viewSourceOf(u);
         if (!sourceDef) continue;
         let used = false;
         const rewrite = (text: string, statements: FileStatements) => {
            let out = text;
            for (const [name, found] of scopeOf(statements)) {
               if (found.def !== sourceDef) continue;
               const call = viewCallPattern(name, u.viewName!);
               if (!new RegExp(call.source).test(out)) continue;
               used = true;
               out = out.replace(
                  call,
                  (_m, before: string, after: string) =>
                     `${before}${identifier(u.generatedQuery!)}${after}`,
               );
            }
            return out;
         };
         query = rewrite(query, compiled.statements);
         for (const entry of compiled.entryOf.values()) {
            lines[entry.index] = rewrite(lines[entry.index], entry.statements);
         }
         if (!used) continue;
         // malloy-text: the upstream's own connection and target, each an identifier (extract-into-invalid)
         generated.push(
            `query: ${identifier(u.generatedQuery)} is ${u.connection}.table('${u.target}') -> { select: * }`,
         );
         copiedFrom.add(u.connection);
         copied.push(u);
         chained = true;
      }
      if (!chained) continue;
      // Only the ancestors the re-rooted text still names: an upstream's
      // origin, read only by the part now read from its copy, is no longer
      // read, so its schema, identity and reachability are not this
      // extract's.
      const idAt = new Map(
         [...compiled.entryOf].map(([id, e]) => [e.index, id] as const),
      );
      // The other lines are a selective import's renames (`source: b2 is
      // base`): each kept when its new name is read, and then what it names.
      const renameAt = new Map<number, string>();
      lines.forEach((line, i) => {
         if (idAt.has(i)) return;
         const renamed = /^\w+: (\S+) is /.exec(line)?.[1];
         if (renamed) renameAt.set(i, renamed.replace(/^`|`$/g, ""));
      });
      const kept = new Set<string>();
      const keptRenames = new Set<number>();
      const keptText = [query, ...generated];
      const read = (name: string) => {
         const named = nameTokenPattern(name);
         return keptText.some((t) => named.test(t));
      };
      for (let grew = true; grew; ) {
         grew = false;
         for (const [id, entry] of compiled.entryOf) {
            if (kept.has(id) || !read(entry.def.name)) continue;
            kept.add(id);
            keptText.push(lines[entry.index]);
            grew = true;
         }
         for (const [i, renamed] of renameAt) {
            if (keptRenames.has(i) || !read(renamed)) continue;
            keptRenames.add(i);
            keptText.push(lines[i]);
            grew = true;
         }
      }
      d.unchained = {
         compileText: d.compileText,
         compileQuery: d.compileQuery,
      };
      d.compileText = [
         ...compiled.flags,
         ...generated,
         ...lines.filter((_, i) => {
            const id = idAt.get(i);
            if (id !== undefined) return kept.has(id);
            return !renameAt.has(i) || keptRenames.has(i);
         }),
         query,
      ].join("\n");
      d.compileQuery = query;
      d.ancestors = d.ancestors.filter((a) =>
         kept.has(`${a.modelPath}\u0000${a.name}`),
      );
      d.readsConnections = [
         ...new Set([
            ...compiled.ownConnections,
            // A re-rooted ancestor names only what its kept text names.
            ...[...kept].flatMap((id) => {
               const entry = compiled.entryOf.get(id)!;
               return entry.connections.filter((c) =>
                  nameTokenPattern(c).test(lines[entry.index]),
               );
            }),
            ...copiedFrom,
         ]),
      ].sort();
   }
   const tableTarget = (r: SourceRead) => {
      if (r.method !== "table" || !bound.has(r.connection)) return undefined;
      const named = extractTargetTableOf(r.connection, r.path ?? "");
      return named === undefined
         ? undefined
         : declarations.find(
              (u) =>
                 u.connection === r.connection &&
                 u.target.toLowerCase() === named,
           );
   };
   /** The definition `def` reads that reads an extract's target, and the target. */
   const readerOf = (
      def: Definition,
      file: FileStatements,
      seen: Set<Definition>,
   ): { reader: string; target: ExtractDeclaration } | undefined => {
      const refs = referencesOf(file.file, def.node);
      for (const r of refs.reads) {
         const target = tableTarget(r);
         if (target) return { reader: def.name, target };
      }
      const visible = scopeOf(file);
      // Only names in a source's place: a dimension or a join's alias that
      // happens to share a target's name is no read of it.
      for (const name of sourceRefNamesOf(file.file, def)) {
         const found = visible.get(name);
         if (!found || found.def === def || seen.has(found.def)) continue;
         seen.add(found.def);
         const target = targetOfDef.get(
            `${found.file.file.modelPath}\u0000${found.def.name}`,
         );
         if (target) return { reader: found.def.name, target };
         const deeper = readerOf(found.def, found.file, seen);
         if (deeper) return { reader: found.def.name, target: deeper.target };
      }
      return undefined;
   };
   for (const file of files) {
      for (const def of file.definitions) {
         if (def.kind === "view" || !storesATable(file.file, def)) continue;
         const own = targetOfDef.get(`${file.file.modelPath}\u0000${def.name}`);
         if (own) continue;
         const read = readerOf(def, file, new Set([def]));
         if (!read) continue;
         readerStored.push({
            modelPath: file.file.modelPath,
            sourceName: def.name,
            line: (def.node.start?.line ?? 1) - 1,
            message: `${def.name} stores a table over ${read.reader}, which reads the extract into ${read.target.connection}.${read.target.target}: an extract's refresh would not rebuild it. Query ${read.reader} itself, which is answered from the extract, or store over the extract query's own source`,
         });
      }
   }

   // A chained extract copies its upstream's copy for no caller, so the
   // upstream's per-caller gates and givens are in its copied query: one
   // reading a gated upstream target through `.table()`, at any depth, is
   // refused as caller-dependent.
   const upstreamsOf = (d: ExtractDeclaration): ExtractDeclaration[] =>
      (readsOf.get(d) ?? []).flatMap((r) => {
         if (r.method !== "table" || !bound.has(r.connection)) return [];
         const named = extractTargetTableOf(r.connection, r.path ?? "");
         return named === undefined
            ? []
            : declarations.filter(
                 (u) =>
                    u !== d &&
                    u.connection === r.connection &&
                    u.target.toLowerCase() === named,
              );
      });
   /**
    * The chain of extracts `d` copies down to a gated one (`d` reads the
    * first, which copies the next, …, the last gated per caller), and why.
    */
   const chainedWhat = (
      d: ExtractDeclaration,
      seen: Set<ExtractDeclaration>,
   ): { chain: string[]; what: string } | undefined => {
      for (const u of upstreamsOf(d)) {
         if (seen.has(u)) continue;
         seen.add(u);
         const own = callerWhatOf.get(u);
         if (own) return { chain: [u.queryName], what: own };
         const deeper = chainedWhat(u, seen);
         if (deeper) {
            return { chain: [u.queryName, ...deeper.chain], what: deeper.what };
         }
      }
      return undefined;
   };
   // What each name stands for in some file, a selective import's rename
   // included, with the files that say so; and each definition's names.
   const meant = new Map<string, Map<unknown, Set<string>>>();
   const namesOf = new Map<unknown, Set<string>>();
   const means = (name: string, what: unknown, modelPath: string) => {
      const by = meant.get(name) ?? new Map<unknown, Set<string>>();
      meant.set(name, by.set(what, (by.get(what) ?? new Set()).add(modelPath)));
      namesOf.set(what, (namesOf.get(what) ?? new Set()).add(name));
   };
   for (const statements of files) {
      const { modelPath } = statements.file;
      for (const def of statements.definitions) {
         if (def.kind !== "view") means(def.name, def, modelPath);
      }
      for (const { select } of statements.imports) {
         for (const [local, remote] of select ?? []) {
            if (local === remote) continue;
            const found = scopeOf(statements).get(local);
            means(local, found?.def ?? select, modelPath);
         }
      }
   }
   for (const d of declarations) {
      const copies = [...upstreamsOf(d), ...(copiedBy.get(d) ?? [])];
      if (copies.length > 0) {
         d.copies = copies.map((u) =>
            `${u.connection}.${u.target}`.toLowerCase(),
         );
      }
      const names = new Set(
         [...compiledOf.get(d)!.entryOf.values()].flatMap((e) => [
            ...(namesOf.get(e.def) ?? []),
         ]),
      );
      const twice = [...names].flatMap((name) => {
         const by = [...meant.get(name)!.values()];
         const modelPaths = [...new Set(by.flatMap((at) => [...at]))].sort();
         return by.length > 1 ? [{ name, modelPaths }] : [];
      });
      if (twice.length > 0) d.namedTwice = twice;
   }
   for (const d of declarations) {
      if (d.callerDependent) continue;
      const chained = chainedWhat(d, new Set([d]));
      if (chained) {
         const [first, ...copies] = chained.chain;
         const root = chained.chain.at(-1)!;
         const through = copies.map((c) => `, which copies ${c}`).join("");
         d.callerDependent = `${d.queryName} reads ${first}${through}, an extract whose copy is gated per caller (it reads ${chained.what}), so its rows depend on the caller: copying it again would serve every caller the rows the gate keeps from some. Read ${root} through a gated source, outside the copied query part, rather than copying it`;
      }
   }

   // A view target is never run live. A definition that calls it at the head
   // of its expression (`query: r is s -> v`, `source: x is s -> v`, on the
   // target's own source) is re-rooted on its generated query; any other use
   // of it (a nest, a refinement inside its source, a call through an
   // extension or a rename of the source) fails the load.
   const headRewrites = new Map<string, TextEdit[]>();
   for (const d of declarations) {
      if (d.targetKind !== "view") continue;
      const home = files.find((f) => f.file.modelPath === d.modelPath)!;
      const sourceDef = home.definitions.find(
         (x) => x.kind === "source" && x.name === d.sourceName,
      );
      const view = d.viewName!;
      for (const file of files) {
         const scope = scopeOf(file);
         // The generated query is visible where the view's file is imported whole.
         const sees =
            file === home ||
            file.imports.some((i) => i.url === home.file.url && !i.select);
         for (const def of file.definitions) {
            // The source's own text holds its views, each read on its own.
            if (def === sourceDef) continue;
            // An extract's own query (a named query, a query-shaped source's
            // query part) is re-rooted on its copy, and its build reads a
            // view call at its head through its compile text: that head
            // takes no rewrite, which would edit text the re-root replaces.
            // Any other use of the view in it is refused as anywhere else.
            const ownExtract = declarations.some(
               (x) =>
                  x.reroot &&
                  x.targetKind !== "view" &&
                  x.modelPath === file.file.modelPath &&
                  x.queryName === def.name,
            );
            if (
               def.kind === "view" &&
               def.parent === d.sourceName &&
               def.name === view
            ) {
               continue;
            }
            const tokens = codeTokens(file.file, def.node);
            const nameOf = (t: ParseToken) => {
               const text = t.text ?? "";
               return file.file.symbol(t) === "BQ_STRING"
                  ? ParseUtil.parseString(text, "`")
                  : text;
            };
            // Whether the definition reaches the target's source at all: by
            // name, through its derivations, or as one of its own views.
            const reaches =
               (def.kind === "view" &&
                  def.parent === d.sourceName &&
                  file === home) ||
               derivesFrom(def, file, sourceDef, scopeOf) ||
               tokens.some((t) => scope.get(nameOf(t))?.def === sourceDef);
            if (!reaches) continue;
            for (let i = 0; i < tokens.length; i++) {
               if (nameOf(tokens[i]) !== view) continue;
               const head =
                  i >= 2 &&
                  file.file.symbol(tokens[i - 1]) === "ARROW" &&
                  tokens[i - 2].tokenIndex === def.exprStart &&
                  scope.get(nameOf(tokens[i - 2]))?.def === sourceDef;
               if (head && ownExtract) continue;
               if (head && sees) {
                  // A stored table that calls the view target at its head
                  // reads the extract's copy, as one over its reader does:
                  // an extract's refresh would not rebuild it.
                  if (
                     def.kind !== "view" &&
                     storesATable(file.file, def) &&
                     !readerStored.some(
                        (r) =>
                           r.modelPath === file.file.modelPath &&
                           r.sourceName === def.name,
                     )
                  ) {
                     const reader = `${d.sourceName} -> ${view}`;
                     readerStored.push({
                        modelPath: file.file.modelPath,
                        sourceName: def.name,
                        line: (def.node.start?.line ?? 1) - 1,
                        message: `${def.name} stores a table over ${reader}, which reads the extract into ${d.connection}.${d.target}: an extract's refresh would not rebuild it. Query ${reader} itself, which is answered from the extract, or store over the extract query's own source`,
                     });
                  }
                  const edits = headRewrites.get(file.file.modelPath) ?? [];
                  edits.push({
                     start: file.file.at(tokens[i - 2].start),
                     end: file.file.at(tokens[i].stop + 1),
                     text: identifier(d.generatedQuery!),
                  });
                  headRewrites.set(file.file.modelPath, edits);
                  continue;
               }
               findings.push({
                  code: "extract-refined",
                  modelPath: file.file.modelPath,
                  line: (def.node.start?.line ?? 1) - 1,
                  message: head
                     ? `${def.name} calls ${d.sourceName} -> ${view}, an extract's target, from a file that does not import ${d.modelPath} whole, so its stored copy is not in scope: import ${d.modelPath} whole`
                     : `${def.name} refines or nests ${view}, an extract's target, so it would run ${view} live: query it as run: ${d.sourceName} -> ${view}, or read the extract through its target's .table()`,
               });
               break;
            }
         }
      }
   }

   // A model-level query refining a named query target before any later
   // stage is compiled against the target's copy at load. The link is
   // followed through aliases and refinements of other queries; a head that
   // does not resolve, but names a target, fails closed.
   const modelRefinements: ExtractModelRefinement[] = [];
   const queryTargets = declarations.filter((d) => d.targetKind === "query");
   for (const file of files) {
      const scope = scopeOf(file);
      for (const def of file.definitions) {
         if (def.kind !== "query" || !def.head) continue;
         const own = headRefinementsOf(call<ParseNode>(def.node, "sqExpr"));
         if (!own || own.length === 0) continue;
         // Follow the head through queries that are aliases or refinements of another.
         const texts: string[] = [];
         const add = (f: ParsedFile, segs: ParseNode[]) => {
            // Outermost first, as a chain reads them down to its head.
            for (const seg of segs) texts.unshift(textOf(f, seg));
         };
         add(file.file, own);
         let name = def.head;
         let at = scope;
         let target: ExtractDeclaration | undefined;
         let unlinked = false;
         for (let depth = 0; depth < 32; depth++) {
            const found = at.get(name);
            if (!found) {
               unlinked = queryTargets.some((d) => d.queryName === name);
               break;
            }
            target = queryTargets.find(
               (d) =>
                  d.modelPath === found.file.file.modelPath &&
                  d.queryName === found.def.name,
            );
            if (target || found.def.kind !== "query" || !found.def.head) break;
            const next = headRefinementsOf(
               call<ParseNode>(found.def.node, "sqExpr"),
            );
            // A query with a later stage is a query of its own: its output
            // is not the target's.
            if (!next || found.def.headOp === "arrow") break;
            add(found.file.file, next);
            name = found.def.head;
            at = scopeOf(found.file);
         }
         if (unlinked) {
            findings.push({
               code: "extract-refined",
               modelPath: file.file.modelPath,
               line: (def.node.start?.line ?? 1) - 1,
               message: `${def.name} refines ${name}, which names an extract's target but could not be resolved to it, so its refinement cannot be checked against the stored copy: import the file that declares ${name}`,
            });
            continue;
         }
         if (!target) continue;
         modelRefinements.push({
            modelPath: file.file.modelPath,
            line: (def.node.start?.line ?? 1) - 1,
            name: def.name,
            declaration: target,
            refinements: texts,
         });
      }
   }
   // A model-level head call of a view target refined in place (`query: x
   // is s -> v + { … }`), which the re-root answers from its copy: compiled
   // against it the same way.
   for (const file of files) {
      const scope = scopeOf(file);
      for (const def of file.definitions) {
         if (def.kind !== "query") continue;
         const call_ = viewRefinementsOf(
            file.file,
            call<ParseNode>(def.node, "sqExpr"),
         );
         if (!call_) continue;
         const source = scope.get(call_.source);
         const target = declarations.find(
            (d) =>
               d.targetKind === "view" &&
               d.viewName === call_.view &&
               d.sourceName === source?.def.name &&
               d.modelPath === source?.file.file.modelPath,
         );
         if (!target) continue;
         modelRefinements.push({
            modelPath: file.file.modelPath,
            line: (def.node.start?.line ?? 1) - 1,
            name: def.name,
            declaration: target,
            refinements: call_.segs.map((seg) => textOf(file.file, seg)),
         });
      }
   }

   // One target, one extract.
   const byTarget = new Map<string, ExtractDeclaration[]>();
   for (const d of declarations) {
      const t = `${d.connection.toLowerCase()}.${d.target.toLowerCase()}`;
      byTarget.set(t, [...(byTarget.get(t) ?? []), d]);
   }
   // Case-insensitively: an address lower-cases the target's name.
   for (const declared of byTarget.values()) {
      if (declared.length < 2) continue;
      // By file and line: files are read concurrently, in no fixed order.
      declared.sort((a, b) =>
         a.modelPath === b.modelPath
            ? a.at.line - b.at.line
            : a.modelPath < b.modelPath
              ? -1
              : 1,
      );
      for (const d of declared) {
         findings.push({
            code: "extract-target-duplicate",
            modelPath: d.modelPath,
            line: d.at.line,
            into: { connection: d.connection, table: d.target },
            message: `${d.queryName} extracts into ${d.connection}.${d.target}, as ${declared
               .filter((o) => o !== d)
               .map((o) => `${o.queryName} (${o.modelPath})`)
               .join(", ")} does: give each extract its own into= target`,
         });
      }
   }
   const rejected = new Set(
      findings
         .filter((f) => f.code === "extract-target-duplicate")
         .map((f) => `${f.modelPath}\u0000${f.line}`),
   );
   const kept = declarations.filter(
      (d) => !rejected.has(`${d.modelPath}\u0000${d.at.line}`),
   );
   const rewrites = new Map<string, TextEdit[]>(headRewrites);
   for (const d of kept) {
      if (!d.reroot) continue;
      rewrites.set(d.modelPath, [
         ...(rewrites.get(d.modelPath) ?? []),
         d.reroot,
      ]);
   }
   return {
      texts: new Map(files.map((f) => [f.file.modelPath, f.file.text])),
      rewrites,
      declarations: kept.sort((a, b) =>
         a.modelPath === b.modelPath
            ? a.queryName < b.queryName
               ? -1
               : 1
            : a.modelPath < b.modelPath
              ? -1
              : 1,
      ),
      findings,
      ...(readerStored.length > 0 ? { readerStored } : {}),
      ...(modelRefinements.length > 0 ? { modelRefinements } : {}),
   };
}

/**
 * An incremental extract's keys (`refresh="incremental"`, `watermark=`, and
 * `merge_key=` and `lookback=`), or undefined for an extract built in full.
 * Each that is wrong is reported through `fail`: a `refresh=` other than
 * `incremental` or `full`, an incremental one with no `watermark=`, a
 * `watermark=`, `merge_key=` or `lookback=` on an extract that is not
 * incremental, a name that is not one plain column, and a `lookback=` that
 * is not a positive duration. That the columns are the query's outputs is
 * checked where the query's columns are known, at its build.
 */
function readIncremental(
   tag: Tag,
   fail: (message: string, code?: string) => void,
): NonNullable<ExtractDeclaration["incrementalBuild"]> | undefined {
   const refresh = tag.has("refresh") ? tag.text("refresh") : undefined;
   if (tag.has("refresh") && refresh !== "incremental" && refresh !== "full") {
      fail(
         'refresh= is incremental or full, as refresh="incremental" watermark="updated_at"',
      );
      return undefined;
   }
   const keys = ["watermark", "merge_key", "lookback"].filter((k) =>
      tag.has(k),
   );
   if (refresh !== "incremental") {
      if (keys.length > 0) {
         fail(
            `${keys.map((k) => `${k}=`).join(", ")} ${keys.length > 1 ? "are" : "is"} read only with refresh="incremental"`,
         );
      }
      return undefined;
   }
   const column = (key: string): string | undefined => {
      if (!tag.has(key)) return undefined;
      const name = tag.text(key);
      if (name === undefined || !PLAIN.test(name)) {
         fail(`${key}= names one output column, as ${key}="updated_at"`);
         return undefined;
      }
      return name;
   };
   const watermark = column("watermark");
   if (!tag.has("watermark")) {
      fail(
         'refresh="incremental" needs watermark=, the output column each delta is bounded on, as watermark="updated_at"',
      );
   }
   const mergeKey = readExtractMergeKey(tag, fail);
   // A duration for a temporal watermark, a number in the column's own
   // units for a numeric one: which one the watermark's type takes is
   // checked where its type is known, at its plan.
   let lookback: string | undefined;
   if (tag.has("lookback")) {
      const text = tag.text("lookback");
      if (
         text === undefined ||
         (freshnessWindowSeconds(text) === undefined &&
            !/^\d+(\.\d+)?$/.test(text))
      ) {
         fail(
            text !== undefined && durationTooLong(text)
               ? `lookback= ${DURATION_TOO_LONG_PROBLEM}`
               : 'lookback= is a positive duration for a date or timestamp watermark (a whole number and one unit, s, m, h, d or w, such as lookback="2d"), or a number in the column\'s own units for a numeric one, such as lookback=100',
         );
      } else {
         lookback = text;
      }
   }
   if (watermark === undefined) return undefined;
   return {
      watermark,
      ...(mergeKey !== undefined ? { mergeKey } : {}),
      ...(lookback !== undefined ? { lookback } : {}),
   };
}

/** The code of an extract `merge_key=` that names more than one column. */
const EXTRACT_MERGE_KEY_INVALID_CODE = "extract-merge-key-invalid";

/**
 * An extract's `merge_key=`: one plain output column, written as a one-item
 * list (`merge_key=["id"]`) or a scalar standing for one. A list of more is
 * refused: an extract's delta replaces by one key column.
 */
function readExtractMergeKey(
   tag: Tag,
   fail: (message: string, code?: string) => void,
): string | undefined {
   if (!tag.has("merge_key")) return undefined;
   const list = tag.array("merge_key");
   if (list !== undefined && list.length > 1) {
      fail(
         'merge_key= names one output column: compound keys are not supported on extracts yet, so write one, as merge_key=["order_id"]',
         EXTRACT_MERGE_KEY_INVALID_CODE,
      );
      return undefined;
   }
   const name = list !== undefined ? list[0]?.text() : tag.text("merge_key");
   if (name === undefined || !PLAIN.test(name)) {
      fail('merge_key= names one output column, as merge_key=["order_id"]');
      return undefined;
   }
   return name;
}

/** The declaration's keys, or undefined with a finding for each that is wrong. */
function readDeclaration(
   tag: Tag,
   /** A finding on it, its message starting with the key it is about. */
   finding: (code: string, message: string) => void,
):
   | Pick<
        ExtractDeclaration,
        | "connection"
        | "target"
        | "freshnessWindow"
        | "freshnessMax"
        | "incrementalBuild"
        | "queryMetadata"
     >
   | undefined {
   let ok = true;
   const fail = (code: string, message: string) => {
      ok = false;
      finding(code, message);
   };
   for (const { path, group, under } of unreadRouteKeys(tag, "extract", {
      countOldForms: true,
   })) {
      fail(
         "extract-unknown-key",
         under !== undefined
            ? `${path}= is not read on #(extract): ${under}= takes one value, not keys of its own`
            : group !== undefined
              ? `${path}= is not read on #(extract): an extract is never answered live, so it takes only freshness.window= and freshness.max=`
              : `${path}= is not read on #(extract), which takes into=, freshness.window=, freshness.max=, refresh=, watermark=, merge_key=, lookback= and query_metadata.<name>=`,
      );
   }
   const into = tag.text("into");
   const parts = into?.split(".") ?? [];
   if (
      into === undefined ||
      parts.length !== 2 ||
      !parts.every((p) => PLAIN.test(p))
   ) {
      fail(
         "extract-into-invalid",
         `into= must name a managed database's connection and a table on it, each a letter or underscore followed by letters, digits and underscores, as into="credible.orders"`,
      );
   }
   const window = tag.text("freshness", "window");
   if (
      tag.has("freshness", "window") &&
      (window === undefined || freshnessWindowSeconds(window) === undefined)
   ) {
      fail(
         "extract-invalid",
         window !== undefined && durationTooLong(window)
            ? `freshness.window= ${DURATION_TOO_LONG_PROBLEM}`
            : `freshness.window ${FRESHNESS_WINDOW_PROBLEM}`,
      );
   }
   const max = tag.text("freshness", "max");
   if (tag.has("freshness", "max")) {
      if (max === undefined || freshnessWindowSeconds(max) === undefined) {
         fail(
            "extract-invalid",
            max !== undefined && durationTooLong(max)
               ? `freshness.max= ${DURATION_TOO_LONG_PROBLEM}`
               : `freshness.max ${FRESHNESS_WINDOW_PROBLEM.replaceAll("freshness.window", "freshness.max")}`,
         );
      }
   }
   const incrementalBuild = readIncremental(tag, (m, code) =>
      fail(code ?? "extract-invalid", m),
   );
   const metadata = writesPath(tag, "query_metadata")
      ? readQueryMetadataGroup(routeGroup(tag, "query_metadata"))
      : undefined;
   if (metadata && "problem" in metadata) {
      fail(metadata.code ?? "extract-invalid", metadata.problem);
   }
   if (!ok || into === undefined) return undefined;
   return {
      connection: parts[0],
      target: parts[1],
      ...(incrementalBuild ? { incrementalBuild } : {}),
      ...(window !== undefined ? { freshnessWindow: window } : {}),
      ...(max !== undefined ? { freshnessMax: max } : {}),
      ...(metadata && "queryMetadata" in metadata
         ? { queryMetadata: metadata.queryMetadata }
         : {}),
   };
}

/** The load error's first line, above each declaration finding's. */
export const EXTRACT_DECLARATIONS_HEADER =
   "The package's #(extract) declarations cannot be bound:";

/** `a` against `b` by UTF-16 code unit, never the locale's collation. */
function compareCodepoints(a: string, b: string): number {
   return a < b ? -1 : a > b ? 1 : 0;
}

/** Every finding, one per line, for a load error. */
export function formatExtractFindings(
   findings: readonly ExtractFinding[],
): string {
   return findings
      .map(
         (f) =>
            `${f.modelPath}${f.line !== undefined ? `:${f.line + 1}` : ""}: [${f.code}] ${f.message}`,
      )
      .join("\n");
}

// ---------------------------------------------------------------------------
// The text a stored table's address hashes.
// ---------------------------------------------------------------------------

/**
 * One definition's text as a stored table's address hashes it
 * (docs/addressing-design.md §1.1): its own canonical text without its name,
 * and each ancestor's, by the same walk an extract's address reads
 * ({@link walkAncestry}).
 */
interface StoredDeclarationText {
   modelPath: string;
   /** A source's or a query's name; a view's as `<source>.<view>`. */
   name: string;
   kind: "source" | "query" | "view";
   /** Its code tokens after its name, one space apart; its notes dropped. */
   body: string;
   /** Each definition it reaches by name, by name then file. */
   ancestors: readonly ExtractAncestor[];
   /** Each selective import's rename its walk passed through (`source: a is b`), sorted. */
   aliases: readonly string[];
   /** Each `given:` it or an ancestor reads, as declared (canonical), sorted. */
   givens: readonly string[];
   /** The compiler flags of its file and its ancestors' files, sorted. */
   flags: readonly string[];
   /** {@link linksOf}: which definition each name read stands for, when the texts alone do not say. */
   links?: readonly unknown[];
   /**
    * Each name it or an ancestor reads as a source that no definition its
    * file sees has, and each given (`$name`) with no declaration, sorted:
    * with any, the text does not hold all the definition reads.
    */
   unresolved: readonly string[];
}

/** One `given:` declaration, and the file whose names its default reads. */
interface GivenDeclaration {
   name: string;
   /** Its canonical text. */
   text: string;
   /** The givens its default reads. */
   reads: readonly string[];
   file: FileStatements;
}

type GivensOf = (file: FileStatements) => ReadonlyMap<string, GivenDeclaration>;

/** Each `given:` a file declares, by name. */
function givenDeclarationsOf(
   statements: FileStatements,
): Map<string, GivenDeclaration> {
   const { file } = statements;
   const out = new Map<string, GivenDeclaration>();
   for (const statement of callList(file.root, "malloyStatement")) {
      const define = call<ParseNode>(statement, "defineGivenStatement");
      for (const def of callList(call(define, "givenDefList"), "givenDef")) {
         const name = idName(file, call(def, "givenNameDef")).replace(
            /^\$/,
            "",
         );
         if (!name) continue;
         out.set(name, {
            name,
            text: canonicalText(file, def),
            reads: [...referencesOf(file, def).givens],
            file: statements,
         });
      }
   }
   return out;
}

/** Each definition's text by `storedTextKey`, computed when it is asked for. */
type StoredDeclarationTexts = Pick<
   ReadonlyMap<string, StoredDeclarationText>,
   "get" | "keys"
>;

/**
 * Every definition of the package at `input.packagePath` (and
 * `input.overlay`), keyed by `storedTextKey` (address/stored_address.ts), as a stored table's
 * text address reads it. A file that does not parse holds none.
 *
 * Every file is read now. One is parsed when a definition that needs it is
 * asked for, but `input.models` and what they import now, with a turn of the
 * event loop between files: name the models the caller will ask about.
 */
export async function storedDeclarationTexts(
   input: Pick<ExtractScanInput, "packagePath" | "overlay"> & {
      /** Package-relative. */
      models?: readonly string[];
   },
): Promise<StoredDeclarationTexts> {
   const root = path.resolve(input.packagePath);
   const overlay = new Map<string, string>();
   for (const [rel, text] of input.overlay ?? []) {
      overlay.set(path.resolve(root, rel), text);
   }
   const tree = await listPackageTree(root);
   const texts = new Map<string, { modelPath: string; text: string }>();
   const reached = new Set<string>();
   const reach = async (abs: string): Promise<void> => {
      if (reached.has(abs)) return;
      reached.add(abs);
      const text = overlay.get(abs) ?? (await readIfPresent(root, abs));
      if (text === undefined) return;
      const url = compileURL(path.relative(root, abs)).href;
      texts.set(url, {
         modelPath: path.relative(root, abs).replace(/\\/g, "/"),
         text,
      });
      for (const imported of importedPathsOf(root, url, text)) {
         await reach(imported);
      }
   };
   const models = tree
      .filter((f) => f.endsWith(MODEL_FILE_SUFFIX))
      .map((f) => path.resolve(f));
   for (const abs of new Set([...models, ...overlay.keys()])) {
      await reach(abs);
   }
   const parsed = new Map<string, FileStatements | undefined>();
   const byUrl: StatementsByUrl = {
      get: (url) => {
         const file = texts.get(url);
         if (file && !parsed.has(url)) {
            parsed.set(url, statementsOfText(url, file.modelPath, file.text));
         }
         return parsed.get(url);
      },
   };
   const yielder = createEventLoopYielder();
   const ahead = new Set((input.models ?? []).map((m) => compileURL(m).href));
   // The set grows as it is walked: each file's imports follow it.
   for (const url of ahead) {
      for (const imported of byUrl.get(url)?.imports ?? []) {
         ahead.add(imported.url);
      }
      await yielder.maybeYield();
   }
   return textsOfFiles(texts, byUrl);
}

/** {@link storedDeclarationTexts} over `paths`' files, which `byUrl` parses. */
function textsOfFiles(
   paths: ReadonlyMap<string, { modelPath: string }>,
   byUrl: StatementsByUrl,
): StoredDeclarationTexts {
   const urlOf = new Map([...paths].map(([url, f]) => [f.modelPath, url]));
   const ancestryFiles = ancestryFilesOf(byUrl);
   const givensByUrl = new Map<string, Map<string, GivenDeclaration>>();
   const givensOf: GivensOf = (file) => {
      const { url } = file.file;
      const held = givensByUrl.get(url) ?? givenDeclarationsOf(file);
      givensByUrl.set(url, held);
      return held;
   };
   type Defined = { file: FileStatements; def: Definition; name: string };
   const definitionsByModel = new Map<string, Map<string, Defined>>();
   /** A model's definitions by key: of two under one name, the last. */
   const definitionsOf = (modelPath: string): Map<string, Defined> => {
      const read = definitionsByModel.get(modelPath);
      if (read) return read;
      const file = byUrl.get(urlOf.get(modelPath) ?? "");
      const definitions = new Map(
         (file?.definitions ?? []).map((def) => {
            const name =
               def.kind === "view" && def.parent
                  ? `${def.parent}.${def.name}`
                  : def.name;
            return [
               storedTextKey(modelPath, name),
               { file: file as FileStatements, def, name },
            ];
         }),
      );
      definitionsByModel.set(modelPath, definitions);
      return definitions;
   };
   const held = new Map<string, StoredDeclarationText | undefined>();
   return {
      get: (key) => {
         if (!held.has(key)) {
            const [modelPath] = JSON.parse(key) as [string, string];
            const found = definitionsOf(modelPath).get(key);
            held.set(
               key,
               found &&
                  storedTextOf(
                     found.file,
                     found.def,
                     found.name,
                     ancestryFiles,
                     (name, from) => givenOf(name, from, byUrl, givensOf),
                  ),
            );
         }
         return held.get(key);
      },
      keys: () =>
         new Map(
            [...urlOf.keys()].flatMap((modelPath) => [
               ...definitionsOf(modelPath),
            ]),
         ).keys(),
   };
}

/**
 * A given `name` as `file` resolves it: its own, else one a file it imports
 * exports (its own, or with an `export { … }` any it lists).
 */
function visibleGivenOf(
   name: string,
   file: FileStatements,
   byUrl: StatementsByUrl,
   givensOf: GivensOf,
   seen: ReadonlySet<FileStatements> = new Set(),
): GivenDeclaration | undefined {
   const own = givensOf(file).get(name);
   if (own !== undefined) return own;
   for (const imported of file.imports) {
      const from = byUrl.get(imported.url);
      const remote = imported.select ? imported.select.get(name) : name;
      if (!from || remote === undefined || seen.has(from)) continue;
      const found = !from.exports
         ? givensOf(from).get(remote)
         : from.exports.has(remote)
           ? visibleGivenOf(
                remote,
                from,
                byUrl,
                givensOf,
                new Set([...seen, file]),
             )
           : undefined;
      if (found !== undefined) return found;
   }
   return undefined;
}

/**
 * A given `name` as `from`, the file that reads it, sees it
 * ({@link visibleGivenOf}): its own file's or an import's, else, for a file
 * that does not compile as it is, the nearest declaration in its import
 * closure, breadth first, as the text closure reaches an ancestor's file
 * through any depth of imports. A selective import brings in only the names
 * it selects, each under its local name: `import { J is K }` reads `J` as
 * that file's `K`, and an import that does not select `K` hides it.
 */
function givenOf(
   name: string,
   from: FileStatements,
   byUrl: StatementsByUrl,
   givensOf: GivensOf,
): GivenDeclaration | undefined {
   const visible = visibleGivenOf(name, from, byUrl, givensOf);
   if (visible !== undefined) return visible;
   const seen = new Set<string>([JSON.stringify([from.file.url, name])]);
   let level = [{ file: from, name }];
   while (level.length > 0) {
      for (const { file, name: local } of level) {
         const found = givensOf(file).get(local);
         if (found !== undefined) return found;
      }
      const next: { file: FileStatements; name: string }[] = [];
      for (const { file, name: local } of level) {
         for (const imported of file.imports) {
            const reached = byUrl.get(imported.url);
            const remote = imported.select ? imported.select.get(local) : local;
            if (!reached || remote === undefined) continue;
            const key = JSON.stringify([imported.url, remote]);
            if (seen.has(key)) continue;
            seen.add(key);
            next.push({ file: reached, name: remote });
         }
      }
      level = next;
   }
   return undefined;
}

/**
 * Which definition each name a stored definition's text reads stands for:
 * `[name, text, [[name read, the entry it stands for], …], [[given read,
 * its declaration], …]]` for the definition itself (entry 0, with no name or
 * text) and each it reaches, in the order the texts name them, so that no
 * file's path is in it. Undefined when the texts and renames alone say it:
 * no two definitions or givens the walk reaches share a name, and no name is
 * read as two. The address holds it only then (`StoredText.links`).
 */
function linksOf(
   file: FileStatements,
   def: Definition,
   files: AncestryFiles,
   givenAt: (
      name: string,
      from: FileStatements,
   ) => GivenDeclaration | undefined,
): unknown[] | undefined {
   const at = new Map<Definition, number>([[def, 0]]);
   const nodes = [{ file, def }];
   const standsFor = new Map<string, unknown>();
   let ambiguous = false;
   let renamedGiven = false;
   const givensRead = new Set<string>();
   const reads = (kind: string, name: string, target: unknown) => {
      const key = `${kind} ${name}`;
      if (standsFor.has(key) && standsFor.get(key) !== target) ambiguous = true;
      standsFor.set(key, target);
   };
   // A default reads only givens declared before it, so the chain ends.
   const givenLink = (
      name: string,
      from: FileStatements,
      depth = 0,
   ): unknown[] => {
      const given = givenAt(name, from);
      reads("given", name, given?.text);
      if (!given || depth > 64) return [name];
      reads("given declared", given.name, given.text);
      givensRead.add(given.text);
      if (given.name !== name) renamedGiven = true;
      return [
         name,
         given.text,
         given.reads.map((read) => givenLink(read, given.file, depth + 1)),
      ];
   };
   const links: unknown[] = [];
   // The list grows as it is walked.
   for (const node of nodes) {
      const refs = files.references(node.file.file, node.def);
      const scope = files.scope(node.file);
      const names = new Set(refs.names);
      if (node.def.parent) names.add(node.def.parent);
      const read: [string, number][] = [];
      for (const name of new Set(namesReadBy(names, node.file, files.scope))) {
         const found = scope.get(name);
         // Its own name, which its text begins with.
         if (!found || found.def === node.def) continue;
         let index = at.get(found.def);
         if (index === undefined) {
            index = nodes.push(found) - 1;
            at.set(found.def, index);
            reads("declared", found.def.name, found.def);
         }
         reads("name", name, found.def);
         read.push([name, index]);
      }
      links.push([
         ...(node.def === def
            ? ["", ""]
            : [node.def.name, files.text(node.file.file, node.def)]),
         read,
         [...refs.givens].map((name) => givenLink(name, node.file)),
      ]);
   }
   // Of one given, a rename leaves no doubt.
   return ambiguous || (renamedGiven && givensRead.size > 1)
      ? links
      : undefined;
}

/** `def`'s text, as a stored table's address hashes it. */
function storedTextOf(
   file: FileStatements,
   def: Definition,
   name: string,
   files: AncestryFiles,
   givenAt: (
      name: string,
      from: FileStatements,
   ) => GivenDeclaration | undefined,
): StoredDeclarationText {
   const own = files.references(file.file, def);
   const walk = newAncestry(
      new Set(own.connections),
      [...own.reads],
      new Set(own.givens),
      file.flags,
   );
   for (const g of own.givens) {
      walk.givenReads.push({ name: g, from: file });
   }
   // A view reads its source, then what its own text names.
   if (def.kind === "view" && def.parent) {
      walkAncestry(walk, [def.parent], file, files, def);
   }
   walkAncestry(walk, own.names, file, files, def);
   const definitionAt = new Set([...walk.entryOf.values()].map((e) => e.index));
   const unresolved = new Set<string>();
   for (const read of [{ statements: file, def }, ...walk.entryOf.values()]) {
      const visible = files.scope(read.statements);
      for (const source of files.sourceNames(read.statements.file, read.def)) {
         if (!visible.has(source)) unresolved.add(source);
      }
   }
   const givens = new Set<string>();
   // The list grows as it is walked: a default can read another given.
   const givenReads = [...walk.givenReads];
   const read = new Set<GivenDeclaration>();
   for (const { name: given, from } of givenReads) {
      const declared = givenAt(given, from);
      givens.add(declared?.text ?? `$${given}`);
      if (!declared) unresolved.add(`$${given}`);
      if (!declared || read.has(declared)) continue;
      read.add(declared);
      for (const name of declared.reads) {
         givenReads.push({ name, from: declared.file });
      }
   }
   const links = linksOf(file, def, files, givenAt);
   return {
      modelPath: file.file.modelPath,
      name,
      kind: def.kind,
      body: codeTokens(file.file, def.node)
         .slice(1)
         .map((t) => t.text ?? "")
         .join(" "),
      ancestors: [...walk.ancestors.values()].sort(
         (a, b) =>
            compareCodepoints(a.name, b.name) ||
            compareCodepoints(a.modelPath, b.modelPath),
      ),
      aliases: walk.ordered
         .filter((_, i) => !definitionAt.has(i))
         .sort(compareCodepoints),
      givens: [...givens].sort(compareCodepoints),
      flags: [...walk.flags].sort(compareCodepoints),
      ...(links ? { links } : {}),
      unresolved: [...unresolved].sort(compareCodepoints),
   };
}
