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
 * `publisher.json`), a `compare=` other than `exact`, two extracts into one
 * target, and a view that refines or nests a view target. A query that
 * reads a given or a gated source is marked caller-dependent, which refuses
 * that extract alone (extract_binding.ts).
 */

import { Annotations, MalloyTranslator } from "@malloydata/malloy";
import { ParseUtil, type Tag } from "@malloydata/malloy-tag";
import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { MODEL_FILE_SUFFIX, NOTEBOOK_FILE_SUFFIX } from "../../constants";
import {
   ImportOutsidePackageError,
   listPackageTree,
   readPackageURL,
} from "../../utils";
import { EXTRACT_KEYS } from "../annotation_reader";
import {
   FRESHNESS_WINDOW_PROBLEM,
   freshnessWindowSeconds,
} from "../materialization/domain/freshness";
import { identifier } from "../malloy_text";
import { parseRouteTag } from "../motly";

/** The route an extract is declared on: `#(extract)`. */
const EXTRACT_ROUTE = "extract";

/** The keys of `#(extract)`'s `freshness` group. */
const EXTRACT_FRESHNESS_KEYS: ReadonlySet<string> = new Set(["window", "max"]);

/**
 * An `into=` part: a letter or underscore, then letters, digits and
 * underscores, as a `.table()` name and a SQL identifier read it bare (an
 * address lower-cases it).
 */
const PLAIN = /^[A-Za-z_][A-Za-z0-9_]*$/;

/** `extract-raw-sql`'s message for author SQL (`what`) on a connection a package extracts into. */
export function extractRawSqlMessage(what: string, connection: string): string {
   return `${what} on '${connection}' is refused in a package that declares extracts into '${connection}': its SQL would run on the storage destination's session, which reads every package's tables. Read the table with ${connection}.table() instead.`;
}

/** A definition a declaration reads, by name. */
export interface ExtractAncestor {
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
   /**
    * Its freshness window, resolved most specific first: the tag's
    * `freshness.window=`, the model file's, then the package's. Absent when
    * no layer sets one.
    */
   freshnessWindow?: string;
   /** `freshness.max=`, from the tag only. */
   freshnessMax?: string;
   /** `refresh=`, `watermark=`, `merge_key=`, `lookback=`, kept for the build. */
   incremental?: Record<string, string>;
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
    * A model that defines the query alone: the compiler flags of the files
    * it reads, its ancestors (each before what reads it), and the query.
    * Compiled before the package (the readers in its file need its table's
    * schema first), so it never reads a reader.
    */
   compileText: string;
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
}

/** Why a declaration cannot be bound: each one fails the package's load. */
export interface ExtractFinding {
   code: string;
   modelPath: string;
   message: string;
   line?: number;
}

export interface ExtractScan {
   declarations: ExtractDeclaration[];
   findings: ExtractFinding[];
}

/** A scan of a package with no extract. */
export const NO_EXTRACTS: ExtractScan = Object.freeze({
   declarations: [],
   findings: [],
}) as ExtractScan;

/** Cheap: whether a file's text could hold an extract note at all. */
const MAY_DECLARE = /\(\s*extract\s*\)/;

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
   const parse = translator.parseStep.step(translator).parse;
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
   };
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
   tags: ParseNode | undefined,
): { text: string; line: number }[] {
   return callList(tags, "annotation").map((note) => {
      const line = (note.start?.line ?? 1) - 1;
      const plain = call<unknown>(note, "ANNOTATION");
      if (plain) {
         return { text: terminalText(plain).replace(/\r\n/g, "\n"), line };
      }
      const block = call<ParseNode>(note, "blockAnnotation");
      const begin = terminalText(call(block, "BLOCK_ANNOTATION_BEGIN"));
      const body = callList(block, "BLOCK_ANNOTATION_TEXT").map(terminalText);
      const text = (begin + dedentBlockLines(body))
         .replace(/\r?\n$/, "")
         .replace(/\r\n/g, "\n");
      return { text, line };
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
   /** Its notes: the block's, then its own, then those around `is`. */
   blockNotes: { text: string; line: number }[];
   notes: { text: string; line: number }[];
   /** The name its expression starts from, when it starts from a name. */
   head?: string;
   /** How the expression goes on from that name. */
   headOp?: "alias" | "refine" | "arrow" | "other";
}

interface FileStatements {
   file: ParsedFile;
   definitions: Definition[];
   /** The file's compiler flags (`##!` notes), which its definitions compile under. */
   flags: string[];
   /** The model file's `## freshness.window=` (or `## materialization.freshness.window=`). */
   modelWindow?: string;
   /** Each import: its resolved URL, and its selected names (local -> remote), if selective. */
   imports: { url: string; select?: Map<string, string> }[];
}

/** The leftmost name of a source or query expression, and how it goes on. */
function headOf(
   file: ParsedFile,
   expr: ParseNode | undefined,
): Pick<Definition, "head" | "headOp"> {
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
         return { head: idName(file, id), headOp };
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

function statementsOf(file: ParsedFile): FileStatements {
   const definitions: Definition[] = [];
   const imports: FileStatements["imports"] = [];
   const flags: string[] = [];
   const modelNotes: { text: string; line: number }[] = [];
   for (const statement of callList(file.root, "malloyStatement")) {
      for (const note of callList(
         call(statement, "docAnnotations"),
         "docAnnotation",
      )) {
         const text = terminalText(call(note, "DOC_ANNOTATION"));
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
            resolved = decodeURI(
               new URL(stringValue(urlText), file.url).toString(),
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
            imports.push({ url: resolved, ...(select ? { select } : {}) });
         }
         continue;
      }
      const defineQuery = call<ParseNode>(statement, "defineQuery");
      const queryDefs = call<ParseNode>(defineQuery, "topLevelQueryDefs");
      if (queryDefs) {
         const blockNotes = noteTexts(call(queryDefs, "tags"));
         for (const def of callList(queryDefs, "topLevelQueryDef")) {
            const isDefine = call<ParseNode>(def, "isDefine");
            definitions.push({
               name: idName(file, call(call(def, "queryName"), "id")),
               kind: "query",
               node: def,
               blockNotes,
               notes: [
                  ...noteTexts(call(def, "tags")),
                  ...callList(isDefine, "tags").flatMap((t) => noteTexts(t)),
               ],
               ...headOf(file, call(def, "sqExpr")),
            });
         }
         continue;
      }
      const defineSource = call<ParseNode>(statement, "defineSourceStatement");
      if (defineSource) {
         const blockNotes = noteTexts(call(defineSource, "tags"));
         for (const def of callList(
            call(defineSource, "sourcePropertyList"),
            "sourceDefinition",
         )) {
            const isDefine = call<ParseNode>(def, "isDefine");
            const name = idName(file, call(call(def, "sourceNameDef"), "id"));
            const expr = call<ParseNode>(call(def, "sqExplore"), "sqExpr");
            const queryNode = queryOfSource(expr);
            definitions.push({
               name,
               kind: "source",
               node: def,
               blockNotes,
               notes: [
                  ...noteTexts(call(def, "tags")),
                  ...callList(isDefine, "tags").flatMap((t) => noteTexts(t)),
               ],
               ...(queryNode ? { queryNode } : {}),
               ...headOf(file, expr),
            });
            definitions.push(...viewsOf(file, def, name));
         }
      }
   }
   const modelWindow = windowOfNotes(file, modelNotes);
   return {
      file,
      definitions,
      imports,
      flags,
      ...(modelWindow !== undefined ? { modelWindow } : {}),
   };
}

/**
 * A query-shaped source's query: its expression when it is `x -> { … }`,
 * or the expression an `extend` of one extends; undefined for a table-shaped
 * source (a table, a `.sql()`, an `extend` or refinement of a source).
 */
function queryOfSource(expr: ParseNode | undefined): ParseNode | undefined {
   let node = expr;
   for (let depth = 0; node && depth < 64; depth++) {
      if (call(node, "ARROW")) return node;
      const inner = callList(node, "sqExpr");
      // Only through an `extend` or parentheses: a refinement is no query.
      if (
         inner.length !== 1 ||
         !(call(node, "exploreProperties") || call(node, "OPAREN"))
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
         const blockNotes = noteTexts(call(node, "tags"));
         for (const def of callList(list, "exploreQueryDef")) {
            const isDefine = call<ParseNode>(def, "isDefine");
            out.push({
               name: idName(file, call(call(def, "exploreQueryNameDef"), "id")),
               kind: "view",
               node: def,
               parent,
               blockNotes,
               notes: [
                  ...noteTexts(call(def, "tags")),
                  ...callList(isDefine, "tags").flatMap((t) => noteTexts(t)),
               ],
            });
         }
         return;
      }
      for (const child of (node as { children?: ParseNode[] }).children ?? []) {
         if (child && typeof child === "object") walk(child, depth + 1);
      }
   };
   walk(source, 0);
   return out;
}

/** The `freshness.window` a model file's `##` notes set, if any. */
function windowOfNotes(
   file: ParsedFile,
   notes: { text: string; line: number }[],
): string | undefined {
   if (notes.length === 0) return undefined;
   try {
      const tag = parseRouteTag(
         new Annotations({
            notes: notes.map((n) => ({
               text: n.text,
               at: {
                  url: file.url,
                  range: {
                     start: { line: n.line, character: 0 },
                     end: { line: n.line, character: 0 },
                  },
               },
            })),
         } as unknown as ConstructorParameters<typeof Annotations>[0]),
         "",
      ).tag;
      return (
         tag.text("materialization", "freshness", "window") ??
         tag.text("freshness", "window")
      );
   } catch {
      return undefined;
   }
}

/** The `#(extract)` tag on a definition's notes, as Malloy merges the route. */
function extractTag(
   file: ParsedFile,
   def: Definition,
): { tag: Tag; problems: string[] } | undefined {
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
   const parsed = parseRouteTag(annotations, EXTRACT_ROUTE);
   return {
      tag: parsed.tag,
      problems: parsed.log
         .filter((m) => m.severity === "error")
         .map((m) => m.message),
   };
}

// ---------------------------------------------------------------------------
// The scan.
// ---------------------------------------------------------------------------

/** What the scan reads: the package's files, with any in-memory replacements. */
export interface ExtractScanInput {
   packagePath: string;
   /**
    * Package-relative paths whose text replaces (or adds to) what is on
    * disk: a what-if compile's replacement and overlay.
    */
   overlay?: ReadonlyMap<string, string>;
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
   // Most packages declare none, and pay one read per file. One that does is
   // parsed whole: a refinement of an extract query may be in any importer.
   let declares = false;
   for (const abs of all) {
      const text = await read(abs);
      if (text !== undefined && MAY_DECLARE.test(text)) declares = true;
   }
   // A notebook's cells are compiled with the package but never bound: an
   // extract declared in one would read its target's name live.
   const notebooks: ExtractFinding[] = [];
   for (const file of tree.filter((f) => f.endsWith(NOTEBOOK_FILE_SUFFIX))) {
      const text = await readIfPresent(root, file);
      if (text !== undefined && MAY_DECLARE.test(text)) {
         notebooks.push({
            code: "extract-in-notebook",
            modelPath: path.relative(root, file).replace(/\\/g, "/"),
            message:
               "#(extract) is declared in a notebook, where it is never bound: declare it in a .malloy file",
         });
      }
   }
   if (!declares) {
      return notebooks.length > 0
         ? { declarations: [], findings: notebooks }
         : NO_EXTRACTS;
   }

   const parsed = new Map<string, FileStatements | null>();
   const load = async (abs: string): Promise<FileStatements | undefined> => {
      if (parsed.has(abs)) return parsed.get(abs) ?? undefined;
      parsed.set(abs, null);
      const text = await read(abs);
      if (text === undefined) return undefined;
      const url = pathToFileURL(abs).toString();
      const file = parseFile(
         url,
         path.relative(root, abs).replace(/\\/g, "/"),
         text,
      );
      if (!file) return undefined;
      const statements = statementsOf(file);
      parsed.set(abs, statements);
      for (const imported of statements.imports) {
         let importPath: string;
         try {
            importPath = path.resolve(fileURLToPath(imported.url));
         } catch {
            continue;
         }
         if (importPath.startsWith(root + path.sep)) await load(importPath);
      }
      return statements;
   };
   for (const abs of all) await load(abs);

   const scan = declarationsOf(
      [...parsed.values()].filter((s): s is FileStatements => !!s),
      await packageWindowOf(root),
   );
   return { ...scan, findings: [...notebooks, ...scan.findings] };
}

/**
 * The package's `materialization.freshness.window` in `publisher.json`, the
 * least specific layer of an extract's window; undefined when it sets none
 * (or the manifest does not parse, which the package's load reports).
 */
async function packageWindowOf(root: string): Promise<string | undefined> {
   const text = await readIfPresent(root, path.join(root, "publisher.json"));
   if (text === undefined) return undefined;
   try {
      const window = (
         JSON.parse(text) as {
            materialization?: { freshness?: { window?: unknown } };
         }
      ).materialization?.freshness?.window;
      return typeof window === "string" ? window : undefined;
   } catch {
      return undefined;
   }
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

/** The definitions visible by name in `file`: its own, then its imports'. */
function scopeOf(
   file: FileStatements,
   byUrl: ReadonlyMap<string, FileStatements>,
   seen: Set<string> = new Set(),
): Map<string, { file: FileStatements; def: Definition }> {
   const scope = new Map<string, { file: FileStatements; def: Definition }>();
   if (seen.has(file.file.url)) return scope;
   seen.add(file.file.url);
   for (const imported of file.imports) {
      const from = byUrl.get(imported.url);
      if (!from) continue;
      const theirs = scopeOf(from, byUrl, seen);
      if (imported.select) {
         for (const [local, remote] of imported.select) {
            const found = theirs.get(remote);
            if (found) scope.set(local, found);
         }
      } else {
         for (const [name, found] of theirs) scope.set(name, found);
      }
   }
   // A view is its source's, never a top-level name.
   for (const def of file.definitions) {
      if (def.kind !== "view") scope.set(def.name, { file, def });
   }
   return scope;
}

/** Identifier tokens' names in `node`, and the connections it names (`x.table(`, `x.sql(`, `x.virtual(`). */
/** One `<connection>.table('<path>')`, `.sql(…)` or `.virtual(…)` a definition names. */
export interface SourceRead {
   connection: string;
   method: "table" | "sql" | "virtual";
   /** A `.table()`'s path, when its argument is a plain string. */
   path?: string;
}

function referencesOf(
   file: ParsedFile,
   node: ParseNode,
): {
   names: Set<string>;
   connections: Set<string>;
   reads: SourceRead[];
   givens: Set<string>;
} {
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
export const EXTRACT_QUERY_NAME = "__publisher_extract_query";

/** The access gates a definition declares on itself: `#(authorize)`, `#(access_filter)`. */
function gateKindsOf(def: Definition): string[] {
   const kinds: string[] = [];
   for (const note of [...def.blockNotes, ...def.notes]) {
      const m = /^#\((authorize|access_filter)\)/.exec(note.text);
      if (m && !kinds.includes(m[1])) kinds.push(m[1]);
   }
   return kinds;
}

/**
 * The `#(column) compare=` declarations on the output fields of `node` (an
 * extract query's own text): each annotated field's name and the value it
 * declares, read from the notes before the field.
 */
function compareDeclarations(
   file: ParsedFile,
   node: ParseNode,
): { field: string; value: string | undefined; line: number }[] {
   if (!node.start || !node.stop) return [];
   const out: { field: string; value: string | undefined; line: number }[] = [];
   let pending: { text: string; line: number }[] = [];
   for (let i = node.start.tokenIndex; i <= node.stop.tokenIndex; i++) {
      const token = file.tokens[i];
      if (!token || (token.channel ?? 0) !== 0) continue;
      const symbol = file.symbol(token);
      if (symbol === "ANNOTATION") {
         pending.push({
            text: (token.text ?? "").replace(/\r?\n$/, ""),
            line: token.line - 1,
         });
         continue;
      }
      if (NOTE_TOKENS.has(symbol)) continue;
      const notes = pending;
      pending = [];
      if (symbol !== "IDENTIFIER" && symbol !== "BQ_STRING") continue;
      const column = notes.filter((n) => /^#\(column\)/.test(n.text));
      if (column.length === 0) continue;
      const annotations = new Annotations({
         notes: column.map((n) => ({
            text: n.text,
            at: {
               url: file.url,
               range: {
                  start: { line: n.line, character: 0 },
                  end: { line: n.line, character: 0 },
               },
            },
         })),
      } as unknown as ConstructorParameters<typeof Annotations>[0]);
      let value: string | undefined;
      try {
         value = parseRouteTag(annotations, "column").tag.text("compare");
      } catch {
         value = undefined;
      }
      const text = token.text ?? "";
      out.push({
         field:
            symbol === "BQ_STRING" ? ParseUtil.parseString(text, "`") : text,
         value,
         line: column[0].line,
      });
   }
   return out;
}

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

/**
 * The named query a view target's calls are re-rooted on: defined at the end
 * of the view's file, over its target's table, and never written to disk
 * (extract_reroot_query.ts).
 */
export function viewRerootQueryName(source: string, view: string): string {
   return `__publisher_extract__${source}__${view}`;
}

/**
 * {@link ExtractDeclaration.reroot} for `def`: its expression (a named
 * query's) or its query (a query-shaped source's, before any `extend`),
 * replaced by its target's table; for a view, a named query over its
 * target's table added at the file's end, which its calls are re-rooted on.
 * The replacement keeps the replaced text's line breaks, so every line after
 * it keeps its number.
 */
function rerootOf(
   file: ParsedFile,
   def: Definition,
   target: TargetOf,
   declared: { connection: string; target: string },
): Pick<ExtractDeclaration, "reroot"> {
   // malloy-text: the declaration's own connection and target, each an identifier (extract-into-invalid)
   const table = `${declared.connection}.table('${declared.target}')`;
   if (target.kind === "view") {
      const end = file.text.length;
      return {
         reroot: {
            start: end,
            end,
            // malloy-text: a select of every column of the target's table, under a generated name
            text: `\nquery: ${viewRerootQueryName(target.sourceName!, target.viewName!)} is ${table} -> { select: * }\n`,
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
         text: `${target.kind === "query" ? `${table} -> { select: * }` : table}${breaks}`,
      },
   };
}

function declarationsOf(
   files: FileStatements[],
   packageWindow: string | undefined,
): ExtractScan {
   const byUrl = new Map(files.map((f) => [f.file.url, f]));
   const findings: ExtractFinding[] = [];
   const declarations: ExtractDeclaration[] = [];
   /** What each declaration's query and ancestors read. */
   const readsOf = new Map<ExtractDeclaration, SourceRead[]>();

   for (const file of files) {
      for (const def of file.definitions) {
         const read = extractTag(file.file, def);
         if (!read) continue;
         const line = (def.node.start?.line ?? 1) - 1;
         const finding = (code: string, message: string) =>
            findings.push({
               code,
               modelPath: file.file.modelPath,
               message,
               line,
            });
         const target = targetOf(file.file, def);
         if ("notQuery" in target) {
            finding(
               "extract-not-query",
               `#(extract) on source ${def.name}: an extract annotates a query-shaped target (a named query, a view, or a source written as a query, as source: ${def.name} is … -> { select: … }), never a table-shaped source`,
            );
            continue;
         }
         const q = target.display;
         const before = findings.length;
         for (const problem of read.problems) {
            finding("extract-invalid", `#(extract) on ${q}: ${problem}`);
         }
         const declared = readDeclaration(read.tag, q, finding);
         if (!declared || findings.length > before) continue;
         // The window, most specific layer first: the tag's, the model
         // file's, the package's. An inherited value that is not a window
         // is the stored tables' to report; an extract reads it as unset.
         const window =
            declared.freshnessWindow ??
            [file.modelWindow, packageWindow].find(
               (w) =>
                  w !== undefined && freshnessWindowSeconds(w) !== undefined,
            );
         if (
            declared.freshnessMax !== undefined &&
            window !== undefined &&
            freshnessWindowSeconds(declared.freshnessMax)! <
               freshnessWindowSeconds(window)!
         ) {
            finding(
               "extract-invalid",
               `#(extract) on ${q}: freshness.max= is shorter than its freshness window (${window}): an extract would fail before it is ever stale`,
            );
            continue;
         }
         const exactCompare: string[] = [];
         for (const c of compareDeclarations(file.file, target.outputs)) {
            if (c.value === "exact") {
               if (!exactCompare.includes(c.field)) exactCompare.push(c.field);
               continue;
            }
            if (c.value === undefined) continue;
            findings.push({
               code: "extract-compare-invalid",
               modelPath: file.file.modelPath,
               line: c.line,
               message: `#(column) on ${q}.${c.field}: compare="${c.value}" is not read; an extract column takes compare="exact" (origin, nocase, noaccent, pad and icu.<locale> are reserved)`,
            });
         }
         if (findings.length > before) continue;
         const own = target.reads.map((n) => referencesOf(file.file, n));
         const connections = new Set(own.flatMap((r) => [...r.connections]));
         const reads: SourceRead[] = own.flatMap((r) => r.reads);
         const givens = new Set(own.flatMap((r) => [...r.givens]));
         const gated: { source: string; kind: string }[] = [];
         const ancestors = new Map<string, ExtractAncestor>();
         // Each ancestor's definition, after those it reads.
         const ordered: string[] = [];
         const flags = new Set(file.flags);
         const visit = (names: Iterable<string>, from: FileStatements) => {
            const visible = scopeOf(from, byUrl);
            for (const name of names) {
               const found = visible.get(name);
               if (!found || found.def === def) continue;
               const id = `${found.file.file.modelPath}\u0000${found.def.name}`;
               const text = canonicalText(found.file.file, found.def.node);
               if (!ancestors.has(id)) {
                  ancestors.set(id, {
                     name: found.def.name,
                     modelPath: found.file.file.modelPath,
                     text,
                  });
                  for (const flag of found.file.flags) flags.add(flag);
                  for (const kind of gateKindsOf(found.def)) {
                     gated.push({ source: found.def.name, kind });
                  }
                  const refs = referencesOf(found.file.file, found.def.node);
                  for (const c of refs.connections) connections.add(c);
                  for (const g of refs.givens) givens.add(g);
                  reads.push(...refs.reads);
                  visit(refs.names, found.file);
                  ordered.push(`${found.def.kind}: ${text}`);
               }
               // A selective import's rename, as the reader spells it.
               if (name !== found.def.name) {
                  const alias = `${found.def.kind}: ${identifier(name)} is ${identifier(found.def.name)}`;
                  if (!ordered.includes(alias)) ordered.push(alias);
               }
            }
         };
         // A view's query reads its source; a source's, its own query.
         if (target.kind === "view") visit([target.sourceName!], file);
         for (const r of own) visit(r.names, file);
         if (target.kind === "source") {
            for (const kind of gateKindsOf(def)) {
               gated.push({ source: def.name, kind });
            }
         }
         const queryText =
            target.kind === "query"
               ? target.expression
               : `${EXTRACT_QUERY_NAME} is ${target.expression}`;
         const callerDependent = givens.size
            ? `the given $${[...givens].sort()[0]}`
            : gated.length
              ? `${gated[0].source}, which is protected by an #(${gated[0].kind}) gate (its own, a joined source's, or inherited from a source it derives from)`
              : undefined;
         const declaration: ExtractDeclaration = {
            modelPath: file.file.modelPath,
            queryName: q,
            targetKind: target.kind,
            ...(target.sourceName ? { sourceName: target.sourceName } : {}),
            ...(target.viewName ? { viewName: target.viewName } : {}),
            ...declared,
            ...(window !== undefined ? { freshnessWindow: window } : {}),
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
               ? {
                    callerDependent: `${q} reads ${callerDependent}, so its rows depend on the caller: read it where the extract is read, on a source over its target's .table(), not in the extract query`,
                 }
               : {}),
            at: { url: file.file.url, line },
            ...rerootOf(file.file, def, target, declared),
         };
         declarations.push(declaration);
         readsOf.set(declaration, reads);
      }
   }

   // An extract's name covers the tables it reads: each `.table()` must name
   // its table in full for its connection's dialect, which the binding checks
   // (extract-table-unqualified). A `.sql()` origin is read by its SQL text,
   // which the address hashes. A connection the package extracts into is
   // bound, and places a bare name in its catalog's main itself.
   const bound = new Set(declarations.map((d) => d.connection));
   // Author SQL on a connection the package extracts into would run on the
   // storage destination's session, which reads every package's tables.
   // A .sql() in a statement that is not a definition is refused when it
   // compiles, by the bound connection itself.
   for (const file of files) {
      for (const def of file.definitions) {
         if (def.kind === "view") continue;
         for (const r of referencesOf(file.file, def.node).reads) {
            if (!bound.has(r.connection) || r.method === "table") continue;
            findings.push({
               code: "extract-raw-sql",
               modelPath: file.file.modelPath,
               line: (def.node.start?.line ?? 1) - 1,
               message: extractRawSqlMessage(
                  `A .${r.method}() source`,
                  r.connection,
               ),
            });
         }
      }
   }
   for (const [d, reads] of readsOf) {
      d.tableReads = reads.filter(
         (r) => r.method === "table" && !bound.has(r.connection),
      );
   }

   // A model-level refinement or nest of a view target would run the view
   // live under another shape: a view on the same source that refines it
   // (`v + { … }`) or nests it (`nest: v`).
   for (const d of declarations) {
      if (d.targetKind !== "view") continue;
      const file = files.find((f) => f.file.modelPath === d.modelPath);
      for (const def of file?.definitions ?? []) {
         if (
            def.kind !== "view" ||
            def.parent !== d.sourceName ||
            def.name === d.viewName
         ) {
            continue;
         }
         const tokens = codeTokens(file!.file, def.node);
         const uses = tokens.some((t, i) => {
            if ((t.text ?? "") !== d.viewName) return false;
            const prev = tokens[i - 1] && file!.file.symbol(tokens[i - 1]);
            const next = tokens[i + 1] && file!.file.symbol(tokens[i + 1]);
            return prev === "NEST" || next === "PLUS";
         });
         if (!uses) continue;
         findings.push({
            code: "extract-refined",
            modelPath: d.modelPath,
            line: (def.node.start?.line ?? 1) - 1,
            message: `${def.name} refines or nests ${d.viewName}, an extract's target, so it would run ${d.viewName} live: query it as run: ${d.sourceName} -> ${d.viewName}, or read the extract through its target's .table()`,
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
      for (const d of declared) {
         findings.push({
            code: "extract-target-duplicate",
            modelPath: d.modelPath,
            line: d.at.line,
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
   return {
      declarations: declarations
         .filter((d) => !rejected.has(`${d.modelPath}\u0000${d.at.line}`))
         .sort((a, b) =>
            a.modelPath === b.modelPath
               ? a.queryName < b.queryName
                  ? -1
                  : 1
               : a.modelPath < b.modelPath
                 ? -1
                 : 1,
         ),
      findings,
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
   fail: (message: string) => void,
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
   const mergeKey = column("merge_key");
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
            'lookback= is a positive duration for a date or timestamp watermark (a whole number and one unit, s, m, h, d or w, such as lookback="2d"), or a number in the column\'s own units for a numeric one, such as lookback="100"',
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

/** The declaration's keys, or undefined with a finding for each that is wrong. */
function readDeclaration(
   tag: Tag,
   queryName: string,
   finding: (code: string, message: string) => void,
):
   | Pick<
        ExtractDeclaration,
        | "connection"
        | "target"
        | "freshnessWindow"
        | "freshnessMax"
        | "incremental"
        | "incrementalBuild"
     >
   | undefined {
   let ok = true;
   const fail = (code: string, message: string) => {
      ok = false;
      finding(code, `#(extract) on ${queryName}: ${message}`);
   };
   for (const [k] of tag.entries()) {
      if (!tag.has(k)) continue;
      if (!EXTRACT_KEYS.has(k)) {
         fail(
            "extract-unknown-key",
            `${k}= is not read on #(extract), which takes into=, freshness.window=, freshness.max=, refresh=, watermark=, merge_key= and lookback=`,
         );
      }
   }
   const freshness = tag.tag("freshness");
   for (const [k] of freshness?.entries() ?? []) {
      if (!freshness?.has(k)) continue;
      if (!EXTRACT_FRESHNESS_KEYS.has(k)) {
         fail(
            "extract-unknown-key",
            `freshness.${k}= is not read on #(extract): an extract is never answered live, so it takes only freshness.window= and freshness.max=`,
         );
      }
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
      fail("extract-invalid", `freshness.window ${FRESHNESS_WINDOW_PROBLEM}`);
   }
   const max = tag.text("freshness", "max");
   if (tag.has("freshness", "max")) {
      if (max === undefined || freshnessWindowSeconds(max) === undefined) {
         fail(
            "extract-invalid",
            `freshness.max ${FRESHNESS_WINDOW_PROBLEM.replaceAll("freshness.window", "freshness.max")}`,
         );
      }
   }
   // Incremental keys are read and kept for the build (phase 3), which
   // validates them as a stored table's are.
   const incremental: NonNullable<ExtractDeclaration["incremental"]> = {};
   for (const key of ["refresh", "watermark", "merge_key", "lookback"]) {
      const value = tag.text(key);
      if (value !== undefined) incremental[key] = value;
   }
   const incrementalBuild = readIncremental(tag, (m) =>
      fail("extract-invalid", m),
   );
   if (!ok || into === undefined) return undefined;
   return {
      connection: parts[0],
      target: parts[1],
      ...(incrementalBuild ? { incrementalBuild } : {}),
      ...(window !== undefined ? { freshnessWindow: window } : {}),
      ...(max !== undefined ? { freshnessMax: max } : {}),
      ...(Object.keys(incremental).length > 0 ? { incremental } : {}),
   };
}

/** The load error's first line, above each declaration finding's. */
export const EXTRACT_DECLARATIONS_HEADER =
   "The package's #(extract) declarations cannot be bound:";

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
