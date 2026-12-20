// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A view target is never run live (docs/extracts.md, "Targets, and running
 * them"). A view cannot be made to read another table, so a caller's call of
 * one is re-rooted per query, as a rewrite of the query's text: `run: s -> v`
 * (and `s -> v -> { … }`, `s -> v + { … }`, and the REST form, `sourceName:
 * s` with `queryName: v`) runs the generated named query the compile defines
 * over its target's table, with the rest of the query kept. A named query and
 * a query-shaped source are re-rooted in the model's text when it compiles
 * (extract_binding.ts, `rerootedFiles`), as is a model's own call of a view
 * target at the head of a definition (extract_scan.ts).
 *
 * Which view a call names is decided from the model the query compiles
 * against, never by name, through the exact-view-call predicate the view
 * leg uses (view_call.ts), with this target: the called source's view must be the target view
 * itself (its IR `location` is the declaration's), and the called source the
 * target's source itself, never an extension of it, whose row scope (a
 * tenant `where:`) the copy does not hold. Anything else that uses the view
 * (a call through an extension, a nest, a parenthesised or extended head, a
 * query that defines one) is refused with 400 `EXTRACT_REFINEMENT_REFUSED`,
 * never run live. A caller may not name a generated query itself.
 */

import {
   ExtractRefinementRefusedError,
   type ExtractDeclaredBy,
} from "../../errors";
import { stripMalloyCommentsAndLiterals } from "../core/malloy_lexer_core";
import { quotedIdentifier } from "../core/malloy_text";
import { malloyIdentifiers } from "../core/query_text";
import {
   calledView,
   isAt,
   namePattern,
   viewCallHead,
   type NameAt,
} from "../core/view_call";
import { MalloyError, type ModelDef } from "@malloydata/malloy";
import {
   markedStagesOf,
   type ExtractQueryTarget,
} from "./extract_query_checks";
import { GENERATED_PREFIX, isGeneratedExtractName } from "./extract_scan";

export type { NameAt } from "../core/view_call";

/** A view target, as the served scan declares it. */
export interface ViewTarget {
   sourceName: string;
   viewName: string;
   /** `<connection>.<name>`, as `into=` names it. */
   declared: string;
   /** The generated named query its calls are re-rooted on. */
   generatedQuery: string;
   sourceAt: NameAt;
   viewAt: NameAt;
   /** The package-relative path of the file that declares it. */
   modelPath?: string;
}

/** What a model says of its sources: the compiled `contents`. */
type Contents = Readonly<
   Record<
      string,
      | {
           location?: {
              url?: string;
              range?: { start?: { line?: number; character?: number } };
           };
           fields?: readonly {
              name?: string;
              as?: string;
              type?: string;
              location?: {
                 url?: string;
                 range?: { start?: { line?: number; character?: number } };
              };
           }[];
        }
      | undefined
   >
>;

/**
 * The view target `<source> -> <view>` calls in `contents`, and whether
 * `<source>` is the target's source itself; undefined when its view is no
 * target (an unrelated source's own view of that name).
 */
function targetCalled(
   contents: Contents,
   targets: readonly ViewTarget[],
   source: string,
   view: string,
): { target: ViewTarget; itself: boolean } | undefined {
   const def = contents[source];
   const field = def?.fields?.find(
      (f) => (f.as ?? f.name) === view && f.type === "turtle",
   );
   if (!field) return undefined;
   const target = targets.find((t) => isAt(field.location, t.viewAt));
   if (target) {
      return { target, itself: isAt(def?.location, target.sourceAt) };
   }
   // Fail closed: a view named as a target, on a source or a view declared
   // in the target's own file, whose location matched none, is never run:
   // a view target is never answered live because matching it missed.
   const named = targets.find(
      (t) =>
         t.viewName === view &&
         (field.location?.url === t.viewAt.url ||
            def?.location?.url === t.sourceAt.url),
   );
   if (named) {
      throw refused(
         `${source} -> ${view} could not be told apart from ${named.sourceName}.${named.viewName}, declared in the same file: give the view another name, or call the target as run: ${named.sourceName} -> ${named.viewName}`,
         named,
      );
   }
   return undefined;
}

/**
 * A refined call of view target `target` that does not compile against its
 * stored copy, in the target's model names: never the re-root or a table.
 */
export function refinementRefused(
   target: ViewTarget,
   error: Error,
): ExtractRefinementRefusedError {
   const needs = error.message
      .split("\n")[0]
      .replaceAll(target.generatedQuery, target.viewName);
   return refused(
      `it does not compile against ${target.sourceName} -> ${target.viewName}'s outputs: ${needs}`,
      target,
   );
}

/** A refined call of a named query target in a query's text. */
interface RefinedQueryCall {
   target: ExtractQueryTarget;
   /** The name the call uses. */
   name: string;
   /** The call as written, `q + { … }`, without what follows it. */
   call: string;
}

/**
 * The refined call of a named query target `query` makes (`run: q + { … }`,
 * `q` the re-root of a target of the package, as its marker says);
 * undefined when it makes none.
 */
export function refinedQueryCall(
   query: string | undefined,
   contents: Readonly<Record<string, unknown>>,
   targets: readonly ExtractQueryTarget[],
): RefinedQueryCall | undefined {
   if (query === undefined) return undefined;
   const stripped = stripMalloyCommentsAndLiterals(query);
   for (const name of new Set(malloyIdentifiers(query))) {
      const def = contents[name];
      if (typeof def !== "object" || def === null) continue;
      if ((def as { type?: unknown }).type !== "query") continue;
      const at = new RegExp(`${namePattern(name)}\\s*\\+\\s*\\{`).exec(
         stripped,
      );
      if (!at) continue;
      const [stage] = markedStagesOf(def as Record<string, unknown>, {
         contents: contents as ModelDef["contents"],
      });
      const target =
         stage?.targets.length === 1
            ? targets.find(
                 (t) =>
                    t.kind === "query" &&
                    t.declaredBy.target.toLowerCase() === stage.targets[0],
              )
            : undefined;
      if (!target) continue;
      // To the refinement's closing brace: comments and literals are blanked.
      let depth = 0;
      for (let i = at.index + at[0].length - 1; i < stripped.length; i++) {
         if (stripped[i] === "{") depth++;
         else if (stripped[i] === "}" && --depth === 0) {
            return { target, name, call: query.slice(at.index, i + 1) };
         }
      }
   }
   return undefined;
}

/**
 * `refined`, which does not compile against its target's stored copy, as
 * the refusal words it in the target's model names: never the re-root or a
 * physical name.
 */
export function queryRefinementRefused(
   refined: RefinedQueryCall,
   error: Error,
): ExtractRefinementRefusedError {
   const needs =
      error instanceof MalloyError
         ? error.problems.find((p) => p.severity === "error")?.message
         : undefined;
   return new ExtractRefinementRefusedError(
      `it does not compile against ${refined.name}'s outputs: ${needs ?? error.message.split("\n")[0]}`,
      refined.target.declaredBy,
   );
}

/** A view target as a refusal names it: its target, source, view and file. */
function declaredByOf(t: ViewTarget): ExtractDeclaredBy {
   return {
      target: t.declared,
      sourceName: t.sourceName,
      viewName: t.viewName,
      modelPath: t.modelPath ?? "",
   };
}

/** The refusal, naming `target` when it is known (the contract's form), else in `message` alone. */
function refused(
   message: string,
   target?: ViewTarget,
): ExtractRefinementRefusedError {
   return new ExtractRefinementRefusedError(
      message,
      target ? declaredByOf(target) : undefined,
   );
}

function notThroughExtension(t: ViewTarget, called: string) {
   return refused(
      // malloy-text: a message naming the author's own source and view, never compiled
      `${called} -> ${t.viewName} calls it through ${called}, which is not ${t.sourceName}: its stored copy holds ${t.sourceName}'s rows, not ${called}'s. Call it as run: ${t.sourceName} -> ${t.viewName}, or read the extract through its target's .table()`,
      t,
   );
}

/**
 * `request` with a call of a view target re-rooted on its stored copy, and
 * the target it calls; undefined when it uses none. Throws
 * {@link ExtractRefinementRefusedError} for any use of a view target that is
 * not a call at the head of the query, and for a caller naming a generated
 * query.
 */
export function rerootViewCall(
   request: { sourceName?: string; queryName?: string; query?: string },
   contents: Contents,
   targets: readonly ViewTarget[],
):
   | {
        request: { sourceName?: string; queryName?: string; query?: string };
        target: ViewTarget;
        refined: boolean;
     }
   | undefined {
   const names = [
      request.sourceName,
      request.queryName,
      ...(request.query !== undefined ? malloyIdentifiers(request.query) : []),
   ];
   if (names.some(isGeneratedExtractName)) {
      throw refused(
         `A query may not name ${GENERATED_PREFIX}…: those names are the extracts compile's own`,
      );
   }
   if (targets.length === 0) return undefined;
   const inScope = (t: ViewTarget) => {
      if (!contents[t.generatedQuery]) {
         throw refused(
            `this model does not import its stored copy: import the file that declares ${t.sourceName} whole, or run the query in it`,
            t,
         );
      }
   };
   if (request.query === undefined) {
      if (!request.sourceName || !request.queryName) return undefined;
      const called = targetCalled(
         contents,
         targets,
         request.sourceName,
         request.queryName,
      );
      if (!called) return undefined;
      if (!called.itself) {
         throw notThroughExtension(called.target, request.sourceName);
      }
      inScope(called.target);
      return {
         request: {
            ...request,
            sourceName: undefined,
            queryName: undefined,
            query: `run: ${quotedIdentifier(called.target.generatedQuery)}`,
         },
         target: called.target,
         refined: false,
      };
   }
   let query = request.query;
   let rerooted: { target: ViewTarget; refined: boolean } | undefined;
   const called = calledView(query, (source, view) =>
      targetCalled(contents, targets, source, view),
   );
   if (called) {
      const { call } = called;
      if (!called.itself) throw notThroughExtension(called.target, call.source);
      inScope(called.target);
      const head = viewCallHead(query, call.source, call.view);
      if (!head) {
         throw refused(
            `this query's call of it could not be read as one: write it as run: ${call.source} -> ${call.view}, with any refinement or later stage after it`,
            called.target,
         );
      }
      query =
         query.slice(0, head.index) +
         quotedIdentifier(called.target.generatedQuery) +
         query.slice(head.index + head.length);
      rerooted = { target: called.target, refined: call.refined };
   }
   // Any other use of a view target (a nest of it, a call through an
   // extension, a parenthesised or extended head, a query defining a call):
   // refused, never run live.
   const stripped = stripMalloyCommentsAndLiterals(query);
   const identifiers = new Set(malloyIdentifiers(query));
   for (const t of targets) {
      if (!new RegExp(namePattern(t.viewName)).test(stripped)) continue;
      for (const name of identifiers) {
         if (!targetCalled(contents, targets, name, t.viewName)) continue;
         if (targetCalled(contents, targets, name, t.viewName)!.target !== t) {
            continue;
         }
         throw refused(
            `this query uses it other than as a call at its head (a nest, a call through another source or an extended or parenthesised head, or a definition calling it), which would run it live. Call it as run: ${t.sourceName} -> ${t.viewName}, with any refinement or later stage after it`,
            t,
         );
      }
   }
   if (!rerooted) return undefined;
   return {
      request: { ...request, query },
      target: rerooted.target,
      refined: rerooted.refined,
   };
}
