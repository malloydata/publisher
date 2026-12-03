// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Running a view target answers from its stored copy, never live
 * (docs/extracts.md, "Targets, and running them"). A view cannot be made to
 * read another table, so a call of it is re-rooted per query, as a rewrite
 * of the query's text: `run: s -> v` (and `s -> v -> { … }`, `s -> v + { … }`,
 * and the REST form, `sourceName: s` with `queryName: v`) runs the named
 * query the compile adds over its target's table
 * (`viewRerootQueryName`), with the rest of the query kept: a caller's
 * query may not read a table itself. A named query and a query-shaped
 * source are re-rooted in the model's text when it compiles
 * (extract_binding.ts, `rerootedFiles`).
 *
 * The rewrite is checked by reading the rewritten text again: a text that
 * still calls the view is refused, never run live.
 */

import { ExtractRefinementRefusedError } from "../../errors";
import { quotedIdentifier } from "../malloy_text";
import { extractRunViewCall } from "../query_text";
import { viewRerootQueryName } from "./extract_scan";

/** A view target, as the served scan declares it. */
export interface ViewTarget {
   sourceName: string;
   viewName: string;
   /** `<connection>.<name>`, as `into=` names it. */
   declared: string;
}

/** The re-root a view target's call reads in place of `<source> -> <view>`. */
export function rerootOf(target: ViewTarget): string {
   return quotedIdentifier(
      viewRerootQueryName(target.sourceName, target.viewName),
   );
}

/** `name` as a regular expression, backticked or not. */
function nameRe(name: string): string {
   const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
   return `(?:\`${escaped}\`|(?<![\\w\`])${escaped}(?![\\w\`]))`;
}

/**
 * `request` with a call of a view target re-rooted on its copy, and the
 * target it calls; undefined when it calls none. `isTarget` says whether
 * `<source>.<view>`, as this model compiles it, is a view target.
 */
export function rerootViewCall(
   request: { sourceName?: string; queryName?: string; query?: string },
   targetOf: (source: string, view: string) => ViewTarget | undefined,
):
   | {
        request: { sourceName?: string; queryName?: string; query?: string };
        target: ViewTarget;
        refined: boolean;
     }
   | undefined {
   if (request.query === undefined) {
      if (!request.sourceName || !request.queryName) return undefined;
      const target = targetOf(request.sourceName, request.queryName);
      if (!target) return undefined;
      return {
         request: {
            ...request,
            sourceName: undefined,
            queryName: undefined,
            query: `run: ${rerootOf(target)}`,
         },
         target,
         refined: false,
      };
   }
   const call = extractRunViewCall(request.query);
   if (!call) return undefined;
   const target = targetOf(call.source, call.view);
   if (!target) return undefined;
   const head = new RegExp(
      `${nameRe(call.source)}\\s*->\\s*${nameRe(call.view)}`,
      "g",
   );
   const matches = [...request.query.matchAll(head)];
   const last = matches.at(-1);
   const refused = () =>
      new ExtractRefinementRefusedError(
         `${quotedIdentifier(call.source)} -> ${quotedIdentifier(call.view)} is an extract's target, answered only from its stored copy, and this query's call of it could not be read as one: write it as run: ${quotedIdentifier(call.source)} -> ${quotedIdentifier(call.view)}, with any refinement or later stage after it`,
      );
   if (!last || last.index === undefined) throw refused();
   const query =
      request.query.slice(0, last.index) +
      rerootOf(target) +
      request.query.slice(last.index + last[0].length);
   const again = extractRunViewCall(query);
   if (again && again.source === call.source && again.view === call.view) {
      throw refused();
   }
   return {
      request: { ...request, query },
      target,
      refined: call.refined,
   };
}
