// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract query runs only in its build. A query rooted at it, by any
 * route (REST `queryName`, an ad-hoc `run:` that starts from it, MCP
 * `execute_query`, a report's tile, a notebook's cell, a data app's call),
 * would read the origin live, so it is refused with a 400
 * `EXTRACT_QUERY_NOT_RUNNABLE` before anything compiles; the extract's
 * rows are read through its target's `.table()`.
 *
 * A caller reaches a named query only by naming it, and a model's own
 * definition built on an extract query already fails the load
 * (`extract-refined`, `extract-query-referenced`), so the caller's names are
 * what is checked: `queryName`, and every identifier of its query text (a
 * name in a string or a comment is none). The
 * names an extract query goes by in one model are its own and those of every
 * query that compiles to the same definition (a selective import's rename).
 * A field or source that shares an extract query's name is refused too,
 * failing closed.
 *
 * Pure.
 */

import { ExtractUnavailableError } from "../../errors";

/** One extract query, as a model may reach it. */
export interface ExtractQueryRef {
   queryName: string;
   /** The file that declares it. */
   modelPath: string;
   /** `<connection>.<name>`, as `into=` names it. */
   target: string;
   /** Its compiled definition in the declaring model, when it compiled. */
   def?: unknown;
}

/** What a definition is, without where or under what name it is written. */
const NOT_THE_DEFINITION = new Set([
   "location",
   "at",
   "annotation",
   "annotations",
   "name",
   "as",
   "modelAnnotation",
]);

function definitionKey(def: unknown): string {
   return JSON.stringify(def, (key, value) =>
      NOT_THE_DEFINITION.has(key) ? undefined : value,
   );
}

const isQuery = (entry: unknown): boolean =>
   !!entry &&
   typeof entry === "object" &&
   (entry as { type?: unknown }).type === "query";

/**
 * Every name a model's `contents` reaches an extract query by: its own
 * name, and every query whose definition is an extract query's.
 */
export function extractQueryNames(
   contents: Readonly<Record<string, unknown>>,
   refs: readonly ExtractQueryRef[],
): Map<string, ExtractQueryRef> {
   const names = new Map<string, ExtractQueryRef>();
   const byKey = new Map<string, ExtractQueryRef>();
   for (const ref of refs) {
      if (ref.def !== undefined) byKey.set(definitionKey(ref.def), ref);
      if (isQuery(contents[ref.queryName])) names.set(ref.queryName, ref);
   }
   if (byKey.size > 0) {
      for (const [name, entry] of Object.entries(contents)) {
         if (!isQuery(entry) || names.has(name)) continue;
         const ref = byKey.get(definitionKey(entry));
         if (ref) names.set(name, ref);
      }
   }
   return names;
}

/**
 * Malloy text's lexemes that are not names: a string ('…', "…", """…"""),
 * a comment (`//`, `--` or `/* … *\/`). A name inside one is not a reference.
 */
const NOT_A_NAME =
   /"""[\s\S]*?"""|'(?:[^'\\\n]|\\.)*'|"(?:[^"\\\n]|\\.)*"|\/\*[\s\S]*?\*\/|(?:\/\/|--)[^\n]*/;

/** Each identifier of Malloy text, a backquoted one unquoted. */
function identifiersOf(text: string): string[] {
   const out: string[] = [];
   const lexemes = new RegExp(
      `(${NOT_A_NAME.source})|\`((?:[^\`\\\\]|\\\\.)*)\`|[A-Za-z_][A-Za-z0-9_]*`,
      "g",
   );
   for (const m of text.matchAll(lexemes)) {
      if (m[1] !== undefined) continue;
      out.push(m[2] !== undefined ? m[2].replace(/\\(.)/g, "$1") : m[0]);
   }
   return out;
}

/** The extract query a request is rooted at, or undefined. */
export function rootedExtractQuery(
   request: { sourceName?: string; queryName?: string; query?: string },
   names: ReadonlyMap<string, ExtractQueryRef>,
): ExtractQueryRef | undefined {
   if (names.size === 0) return undefined;
   if (!request.sourceName && request.queryName) {
      const named = names.get(request.queryName);
      if (named) return named;
   }
   if (request.query) {
      for (const id of identifiersOf(request.query)) {
         const named = names.get(id);
         if (named) return named;
      }
   }
   return undefined;
}

/** The 400 for a query rooted at extract query `ref`: permanent, never retried. */
export function extractQueryNotRunnable(
   ref: ExtractQueryRef,
): ExtractUnavailableError {
   return new ExtractUnavailableError(
      "EXTRACT_QUERY_NOT_RUNNABLE",
      ref.target,
      { queryName: ref.queryName, modelPath: ref.modelPath },
   );
}
