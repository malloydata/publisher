// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One Malloy file's parse tree, as Malloy's own translator parses it: its
 * tokens, its tree, and how to read both. The extract scan and the
 * declared-parent reader (malloy_adapter/declared_parents.ts) read files
 * through it, so there is one parser setup.
 *
 * Malloy has no public parse-only API, so this is the one adapter that reads
 * its parser's internals; each read is marked `MALLOY-GAP`. A reader of
 * Malloy's parse tree goes through it rather than reaching past Malloy itself.
 *
 * The tree's rules are named by the parser's rule-name table
 * ({@link malloyRuleNames}), not by context class names, so a reader can say
 * which rules it relies on and check they still exist.
 */

// MALLOY-GAP: no public parse-only API; the translator's parse step is the parser.
import { MalloyTranslator } from "@malloydata/malloy";
import { ParseUtil } from "@malloydata/malloy-tag";
import { createRequire } from "module";
import { logger } from "../../logger";

export interface ParseToken {
   type: number;
   text?: string;
   start: number;
   stop: number;
   line: number;
   channel?: number;
   tokenIndex: number;
}

export type ParseNode = Record<string, unknown> & {
   start?: ParseToken;
   stop?: ParseToken;
};

/** Call a context's generated accessor (a rule or token name). */
export function call<T>(
   node: ParseNode | undefined,
   name: string,
): T | undefined {
   if (!node) return undefined;
   // MALLOY-GAP: a context's accessors are the generated parser's, not public Malloy.
   const accessor = node[name];
   return typeof accessor === "function"
      ? (accessor.call(node) as T)
      : undefined;
}

/** {@link call}, as a list. */
export function callList(
   node: ParseNode | undefined,
   name: string,
): ParseNode[] {
   const out = call<ParseNode[] | ParseNode>(node, name);
   if (!out) return [];
   return Array.isArray(out) ? out : [out];
}

/** The tokens and tree of one file, and how to read them. */
export interface ParsedFile {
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

/** Parse `text` as the file at `url`, as Malloy's translator parses it. */
export function parseFile(
   url: string,
   modelPath: string,
   text: string,
): ParsedFile | undefined {
   // MALLOY-GAP: no public parse-only API; run only the translator's parse step.
   const translator = new MalloyTranslator(url, null, {
      urls: { [url]: text },
   });
   const step = translator.parseStep.step(translator);
   const parse = step.parse;
   if (!parse) return undefined;
   // MALLOY-GAP: the token stream and its vocabulary are ANTLR's, not public Malloy.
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

/** The source text of `node`. */
export function textOf(file: ParsedFile, node: ParseNode | undefined): string {
   if (!node?.start || !node.stop) return "";
   return file.text.slice(
      file.at(node.start.start),
      file.at(node.stop.stop + 1),
   );
}

/** An identifier's name, with Malloy's own backtick decoding. */
export function idName(file: ParsedFile, node: ParseNode | undefined): string {
   const text = textOf(file, node);
   return text.startsWith("`") ? ParseUtil.parseString(text, "`") : text;
}

const RUN_MALLOY_PARSER = "@malloydata/malloy/lang/run-malloy-parser";

/** Malloy's parser rule-name table could not be loaded from this Malloy release. */
export class MalloyParserUnavailableError extends Error {
   constructor(cause: unknown) {
      super(
         `Malloy's parser rule-name table could not be loaded from ${RUN_MALLOY_PARSER}: ${cause instanceof Error ? cause.message : String(cause)}`,
         { cause },
      );
      this.name = "MalloyParserUnavailableError";
   }
}

/** Malloy's parser module, required relative to Malloy's own entry. */
function requireMalloyParser(): unknown {
   // MALLOY-GAP: the parser is not a public export and the package's exports
   // map closes its path to a static import.
   const entry = createRequire(import.meta.url).resolve("@malloydata/malloy");
   return createRequire(entry)("./lang/run-malloy-parser");
}

let parserModule: () => unknown = requireMalloyParser;
let ruleNames: readonly string[] | MalloyParserUnavailableError | undefined;
let parserGeneration = 0;

/**
 * Which parser answers now: it changes each time the test seam swaps it, so
 * a cache of what the parser read keys on it and never answers from the
 * previous one.
 */
export function malloyParserGeneration(): number {
   return parserGeneration;
}

/** Test seam: swaps how Malloy's parser module is required, and forgets the table. */
export function setMalloyParserModuleForTest(load?: () => unknown): void {
   parserModule = load ?? requireMalloyParser;
   ruleNames = undefined;
   parserGeneration += 1;
}

function loadedRuleNames(): readonly string[] | MalloyParserUnavailableError {
   if (ruleNames === undefined) ruleNames = loadRuleNames();
   return ruleNames;
}

/**
 * The parser's rule-name table: a context's `ruleIndex` indexes it. Read off
 * the parser Malloy's own `makeMalloyParser` builds (authorize.ts reads the
 * same module). Undefined when a release moves it: the failure is logged once
 * at error and {@link malloyParserUnavailable} reports it, and a reader that
 * needs the table proves nothing, so what it would serve answers live.
 */
export function malloyRuleNames(): readonly string[] | undefined {
   const loaded = loadedRuleNames();
   return loaded instanceof MalloyParserUnavailableError ? undefined : loaded;
}

/** Why the parser's rule-name table did not load; undefined when it did. */
export function malloyParserUnavailable():
   | MalloyParserUnavailableError
   | undefined {
   const loaded = loadedRuleNames();
   return loaded instanceof MalloyParserUnavailableError ? loaded : undefined;
}

function loadRuleNames(): readonly string[] | MalloyParserUnavailableError {
   try {
      const loaded = parserModule() as {
         makeMalloyParser?: (code: string) => {
            parser?: { ruleNames?: unknown };
         };
      };
      const names = loaded.makeMalloyParser?.("").parser?.ruleNames;
      if (!Array.isArray(names) || !names.every((n) => typeof n === "string")) {
         throw new Error("makeMalloyParser built no rule-name table");
      }
      return names as string[];
   } catch (err) {
      const error = new MalloyParserUnavailableError(err);
      logger.error(error.message, { module: RUN_MALLOY_PARSER });
      return error;
   }
}

/** A tree node's children: rules and tokens, in order. */
export function childrenOf(node: ParseNode | undefined): ParseNode[] {
   // MALLOY-GAP: a context's children are ANTLR's, not public Malloy.
   const children = (node as { children?: unknown } | undefined)?.children;
   return Array.isArray(children) ? (children as ParseNode[]) : [];
}

/** A rule node's index in {@link malloyRuleNames}; undefined for a token. */
export function ruleIndexOf(node: ParseNode | undefined): number | undefined {
   // MALLOY-GAP: a context's rule index is ANTLR's, not public Malloy.
   const index = (node as { ruleIndex?: unknown } | undefined)?.ruleIndex;
   return typeof index === "number" ? index : undefined;
}

/** A token node's token; undefined for a rule. */
export function tokenOf(node: ParseNode | undefined): ParseToken | undefined {
   // MALLOY-GAP: a token node's symbol is ANTLR's, not public Malloy.
   const symbol = (node as { symbol?: unknown } | undefined)?.symbol;
   return symbol && typeof symbol === "object"
      ? (symbol as ParseToken)
      : undefined;
}
