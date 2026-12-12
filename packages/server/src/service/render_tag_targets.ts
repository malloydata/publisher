// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type * as Malloy from "@malloydata/malloy-interfaces";
import { queryToMalloy } from "@malloydata/malloy-interfaces";

/** One query whose compiled result the render-tag check reads. */
export interface RenderTagTarget {
   /** Names the target in a finding: the query, or `source -> view`. */
   label: string;
   queryString: string;
}

/**
 * The queries a model's render-tag check prepares: every annotated top-level
 * named query and every annotated view declared on a source. Shared by the
 * package-load worker, which prepares them alongside the model's compile, and
 * `Model.validateRenderTags`, which prepares them itself when the worker did
 * not, so the two can never disagree about what is checked.
 */
export function renderTagTargets(
   queries: readonly { name?: string; annotations?: unknown[] }[] | undefined,
   sources:
      | readonly {
           name?: string;
           views?: { name?: string; annotations?: unknown[] }[];
        }[]
      | undefined,
): RenderTagTarget[] {
   const targets: RenderTagTarget[] = [];
   for (const query of queries ?? []) {
      // Only an annotated, named query can carry a render tag; skip the rest
      // rather than compiling every query in the package.
      if (!query.name || !query.annotations?.length) {
         continue;
      }
      targets.push({
         label: query.name,
         queryString: queryToMalloy({
            definition: { kind: "query_reference", name: query.name },
         }),
      });
   }
   for (const source of sources ?? []) {
      if (!source.name) continue;
      for (const view of source.views ?? []) {
         // Render tags live on the view's own or inherited annotations, not
         // via source-to-view inheritance, so an unannotated view has nothing
         // to validate. (Model-level `##` tags are theme/config, not the
         // child-only chart tags this guards against.)
         if (!view.name || !view.annotations?.length) {
            continue;
         }
         // Printed by Malloy, which quotes a name that needs it: an unquoted
         // `gated-source` fails to lex, and the prepare would silently skip
         // the very view this validates.
         targets.push({
            label: `${source.name} -> ${view.name}`,
            queryString: queryToMalloy(viewCall(source.name, view.name)),
         });
      }
   }
   return targets;
}

/** `run: source -> view`, as a query Malloy prints. */
function viewCall(source: string, view: string): Malloy.Query {
   return {
      definition: {
         kind: "arrow",
         source: { kind: "source_reference", name: source },
         view: { kind: "view_reference", name: view },
      },
   };
}
