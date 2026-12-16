// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The exact-view-call predicate, and the spans a re-root writes over: one
 * module for both re-roots, with two targets.
 *
 * A stored view answers a query only when the query calls it at its head,
 * `run: <source> -> <view>` (refined, `+ { … }`, or going on, `-> { … }`),
 * read from the query's text (`extractRunViewCall`), and the called view is
 * the stored one, decided from the compiled model, never by name. Each target
 * says which view a call names and whether its source is the declaring one:
 *
 * - the view leg (serve/view_variants.ts): by the called source's sourceID
 *   and the persisted view's plan; a call that names none is not the leg's;
 * - an extract's view target (extracts/extract_reroot_query.ts): by the IR
 *   `location` of the view and of its source ({@link isAt}).
 *
 * Each keeps its own outcome for a call the predicate finds: the view leg
 * declines a refinement (`SHAPE_MISMATCH`, answered live), an extract
 * re-roots it on its copy, and refuses a call through another source with
 * 400 `EXTRACT_REFINEMENT_REFUSED` (never live).
 *
 * The spans: a name as written or backquoted, as a whole token
 * ({@link nameTokenPattern}), and a call of a view in canonical text
 * ({@link viewCallPattern}) or in a caller's text ({@link viewCallHead}),
 * which a re-root replaces.
 *
 * Pure.
 */

import { extractRunViewCall, type RunViewCall } from "./query_text";

/** Where a name is, as Malloy's IR records a definition's `location`. */
export interface NameAt {
   url: string;
   line: number;
   character: number;
}

/** An IR `location`, as a compiled definition carries it. */
export interface IRLocation {
   url?: string;
   range?: { start?: { line?: number; character?: number } };
}

/** Whether IR `location` names `at`. */
export function isAt(location: IRLocation | undefined, at: NameAt): boolean {
   return (
      location?.url === at.url &&
      location.range?.start?.line === at.line &&
      location.range?.start?.character === at.character
   );
}

/**
 * A target of the predicate: the stored view `<source> -> <view>` calls, and
 * whether `<source>` is that view's declaring source itself; undefined when
 * the call names none of its views.
 */
export type ViewCallTarget<T> = (
   source: string,
   view: string,
) => { target: T; itself: boolean } | undefined;

/** A call at a query's head of a stored view `target` finds. */
export interface ViewCall<T> {
   call: RunViewCall;
   target: T;
   /** The called source is the view's declaring source, not an extension. */
   itself: boolean;
}

/**
 * The stored view `query` calls at its head, as `target` finds it, or
 * undefined when the query is no such call.
 */
export function calledView<T>(
   query: string | undefined,
   target: ViewCallTarget<T>,
): ViewCall<T> | undefined {
   const call = extractRunViewCall(query);
   if (!call) return undefined;
   const found = target(call.source, call.view);
   return found ? { call, ...found } : undefined;
}

function escaped(name: string): string {
   return name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/** `name` as a regular expression, backticked or not, never inside another name. */
export function namePattern(name: string): string {
   const plain = escaped(name);
   return `(?:\`${plain}\`|(?<![\\w\`])${plain}(?![\\w\`]))`;
}

/**
 * Where the last call `<source> -> <view>` stands in `query` (Malloy runs
 * the last statement), either name as written or backquoted; undefined when
 * the text does not show it as one.
 */
export function viewCallHead(
   query: string,
   source: string,
   view: string,
): { index: number; length: number } | undefined {
   const head = new RegExp(
      `${namePattern(source)}\\s*->\\s*${namePattern(view)}`,
      "g",
   );
   const last = [...query.matchAll(head)].at(-1);
   if (!last || last.index === undefined) return undefined;
   return { index: last.index, length: last[0].length };
}

/**
 * A call of view `view` on source `source` in canonical text (code tokens
 * one space apart), either name as written or backquoted: the text before
 * and after it are groups 1 and 2.
 */
export function viewCallPattern(source: string, view: string): RegExp {
   const name = (n: string) => `(?:${escaped(n)}|\`${escaped(n)}\`)`;
   return new RegExp(
      `(^|[\\s(])${name(source)} -> ${name(view)}(?=$|[\\s)])()`,
      "g",
   );
}

/** `name` as a whole token of canonical text, as written or backquoted. */
export function nameTokenPattern(name: string): RegExp {
   const plain = escaped(name);
   return new RegExp(`(^|[^\\w\`])(?:${plain}|\`${plain}\`)(?=$|[^\\w\`])`);
}
