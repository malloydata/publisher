// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The source a declaration names as its parent, read from Malloy's own parse
 * tree, and resolved to a `sourceID` in the declaring file's own compile.
 *
 * Malloy's compile records no parent for a refinement of a table-backed
 * source (it sets `extends` only over a query or SQL source), so a
 * declaration's parent is read from its text. The parse tree gives it for
 * every form a refinement is written in:
 *
 *     source: r is base                                   rename
 *     source: e is base extend { … }                      extend
 *     source: i is base include { … }                     include
 *     source: b is base include { … } extend { … }        include
 *     source: p is base(k is 1) extend { … }              (with arguments)
 *
 * and none for any other (`base -> { … }`, `conn.table(…)`, `compose(…)`).
 * The name is resolved as the declaring file binds it: its own compile's
 * `contents`, never another model's namespace, which may hold a namesake.
 *
 * Rule names can change when Malloy is upgraded, so the reader names each
 * rule it relies on ({@link DECLARED_PARENT_RULES}) and reads the tree by the
 * parser's rule-name table; when one is missing it reads nothing, and a
 * source with no parent answers live. declared_parent.spec.ts fails loudly
 * when the shape changes.
 */

import {
   childrenOf,
   idName,
   malloyRuleNames,
   parseFile,
   ruleIndexOf,
   tokenOf,
   type ParsedFile,
   type ParseNode,
} from "../../malloy_adapter/parse_tree";
import { parseSourceID } from "../../source_id";

/** The grammar rules the reader walks, by the parser's rule-name table. */
export const DECLARED_PARENT_RULES = [
   "sourceDefinition",
   "sourceNameDef",
   "id",
   "sqExplore",
   "sqExpr",
   "includeBlock",
   "exploreProperties",
   "sourceArguments",
] as const;

/** The tokens the reader expects between a refinement's parts. */
export const DECLARED_PARENT_TOKENS = [
   "EXTEND",
   "INCLUDE",
   "OPAREN",
   "CPAREN",
] as const;

/**
 * How a declaration refines its parent: a bare `rename`, an `extend`, or an
 * `include` (with or without a trailing `extend`).
 */
export type DeclaredHop = "rename" | "extend" | "include";

/** A declaration's parent, as its text names it. */
export interface DeclaredParent {
   /** The name the declaration reads, as the declaring file binds it. */
   name: string;
   hop: DeclaredHop;
   /** It invokes the parent with arguments (`base(k is 1)`). */
   arguments: boolean;
}

type Rule = (typeof DECLARED_PARENT_RULES)[number];

const [EXTEND, INCLUDE, OPAREN, CPAREN] = DECLARED_PARENT_TOKENS;

/** Each source the file declares at top level, by name; null when declared twice. */
type FileParents = Map<string, DeclaredParent | null>;

/** Parsed files, by URL and text: a small bound, since a package walk rereads a few. */
const parsed = new Map<string, FileParents | undefined>();
const PARSED_LIMIT = 64;

/**
 * The parent the declaration of `sourceName` in the file at `url` (its text
 * `text`) names, or undefined: no such declaration, not a refinement, or a
 * file the reader cannot read.
 */
export function declaredParentOf(
   text: string,
   url: string,
   sourceName: string,
): DeclaredParent | undefined {
   return parentsOf(text, url)?.get(sourceName) ?? undefined;
}

/** Every top-level source's parent in a file, memoised by its text. */
function parentsOf(text: string, url: string): FileParents | undefined {
   const key = `${url}\u0000${text}`;
   if (parsed.has(key)) return parsed.get(key);
   const out = readParents(text, url);
   if (parsed.size >= PARSED_LIMIT) {
      parsed.delete(parsed.keys().next().value as string);
   }
   parsed.set(key, out);
   return out;
}

function readParents(text: string, url: string): FileParents | undefined {
   const table = malloyRuleNames();
   if (!table) return undefined;
   const index = new Map<Rule, number>();
   for (const rule of DECLARED_PARENT_RULES) {
      const at = table.indexOf(rule);
      if (at < 0) return undefined;
      index.set(rule, at);
   }
   let file: ParsedFile | undefined;
   try {
      file = parseFile(url, url, text);
   } catch {
      return undefined;
   }
   if (!file || file.syntaxError) return undefined;
   const reader = new TreeReader(file, index);
   const out: FileParents = new Map();
   for (const def of reader.sourceDefinitions(file.root)) {
      const name = reader.declaredName(def);
      if (name === undefined) continue;
      out.set(name, out.has(name) ? null : (reader.parentOf(def) ?? null));
   }
   return out;
}

class TreeReader {
   constructor(
      private readonly file: ParsedFile,
      private readonly index: ReadonlyMap<Rule, number>,
   ) {}

   private is(node: ParseNode | undefined, rule: Rule): boolean {
      const at = ruleIndexOf(node);
      return at !== undefined && at === this.index.get(rule);
   }

   private rules(node: ParseNode): ParseNode[] {
      return childrenOf(node).filter((c) => ruleIndexOf(c) !== undefined);
   }

   private tokens(node: ParseNode): string[] {
      return childrenOf(node).flatMap((c) => {
         const token = tokenOf(c);
         return token ? [this.file.symbol(token)] : [];
      });
   }

   /** Every `sourceDefinition` under `node`, not looking inside one. */
   sourceDefinitions(node: ParseNode): ParseNode[] {
      if (this.is(node, "sourceDefinition")) return [node];
      return this.rules(node).flatMap((c) => this.sourceDefinitions(c));
   }

   /** The name a `sourceDefinition` declares. */
   declaredName(def: ParseNode): string | undefined {
      const nameDef = this.rules(def).find((c) => this.is(c, "sourceNameDef"));
      const id = nameDef && this.rules(nameDef).find((c) => this.is(c, "id"));
      return id ? idName(this.file, id) : undefined;
   }

   /** The parent a `sourceDefinition`'s expression names. */
   parentOf(def: ParseNode): DeclaredParent | undefined {
      const explore = this.rules(def).find((c) => this.is(c, "sqExplore"));
      if (!explore) return undefined;
      const parts = this.rules(explore);
      if (parts.length !== 1 || !this.is(parts[0], "sqExpr")) return undefined;
      return this.parentOfExpr(parts[0], 0);
   }

   private parentOfExpr(
      expr: ParseNode,
      depth: number,
   ): DeclaredParent | undefined {
      if (depth > 64) return undefined;
      const rules = this.rules(expr);
      const tokens = this.tokens(expr);
      const [first, ...rest] = rules;
      if (!first) return undefined;
      // `name` or `name(args)`.
      if (this.is(first, "id")) {
         if (tokens.length > 0) return undefined;
         if (!rest.every((r) => this.is(r, "sourceArguments")))
            return undefined;
         if (rest.length > 1) return undefined;
         return {
            name: idName(this.file, first),
            hop: "rename",
            arguments: rest.length === 1,
         };
      }
      if (!this.is(first, "sqExpr")) return undefined;
      // `( … )`, read as what it wraps.
      if (
         rest.length === 0 &&
         tokens.length === 2 &&
         tokens[0] === OPAREN &&
         tokens[1] === CPAREN
      ) {
         return this.parentOfExpr(first, depth + 1);
      }
      // `<expr> include { … }`, `<expr> extend { … }`, or both.
      const refines =
         rest.length > 0 &&
         rest.every(
            (r) =>
               this.is(r, "includeBlock") || this.is(r, "exploreProperties"),
         ) &&
         tokens.length === rest.length &&
         tokens.every((t) => t === EXTEND || t === INCLUDE);
      if (!refines) return undefined;
      const inner = this.parentOfExpr(first, depth + 1);
      if (!inner) return undefined;
      const includes =
         inner.hop === "include" ||
         rest.some((r) => this.is(r, "includeBlock"));
      return { ...inner, hop: includes ? "include" : "extend" };
   }
}

/** The compiled model shape a name is resolved in. */
interface DeclaringModel {
   modelID?: unknown;
   contents?: Record<string, unknown>;
}

/**
 * The `sourceID` `name` reads in the file at `url`, by that file's own
 * compile: `model` must be the model compiled from `url` (its `modelID`),
 * and binds `name` to a source. Undefined otherwise.
 */
export function resolveInDeclaringFile(
   name: string,
   url: string,
   model: unknown,
): string | undefined {
   const m = model as DeclaringModel | undefined;
   if (typeof m?.modelID !== "string" || !sameFile(m.modelID, url)) {
      return undefined;
   }
   const def = m.contents?.[name] as { sourceID?: unknown } | undefined;
   return typeof def?.sourceID === "string" ? def.sourceID : undefined;
}

/**
 * The parent `sourceID` declares, resolved in its declaring file's own
 * compile, with the hop that reaches it. `fileText` reads the declaring file;
 * `declaringModels` are the compiled models that may be that file's (the
 * first whose `modelID` is the file is used).
 */
export function declaredParentID(
   sourceID: string,
   fileText: (url: string) => string | undefined,
   declaringModels: readonly unknown[],
): (DeclaredParent & { sourceID: string }) | undefined {
   const split = parseSourceID(sourceID);
   if (!split) return undefined;
   const text = fileText(split.url);
   if (text === undefined) return undefined;
   const parent = declaredParentOf(text, split.url, split.name);
   if (!parent) return undefined;
   for (const model of declaringModels) {
      const id = resolveInDeclaringFile(parent.name, split.url, model);
      if (id !== undefined) return { ...parent, sourceID: id };
   }
   return undefined;
}

function sameFile(a: string, b: string): boolean {
   try {
      return new URL(a).href === new URL(b).href;
   } catch {
      return a === b;
   }
}
