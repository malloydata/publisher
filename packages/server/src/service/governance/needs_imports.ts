// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Whether a query of a model has to read the models of the files that it imports. */

import {
   governanceRouteOf,
   publisherRouteOf,
} from "../core/annotations/annotation_reader";

/** The stages of a query: their filters belong to the query, not to a source. */
const STAGES: ReadonlySet<unknown> = new Set([
   "reduce",
   "project",
   "partial",
   "index",
   "raw",
]);

/**
 * Whether a check of a query over `root`, a compiled model with all that it holds of the
 * files it imports, may ask for the model of one of those files. Such a check starts from
 * the filter of a source, or from a note that governs or filters, and looks for where it
 * was written ({@link SiblingModelDefResolver}). False only where there is neither, in
 * what is imported too. Reading a stored table asks as well, which no model says.
 */
export function needsImports(root: unknown): boolean {
   const seen = new Set<object>();
   const stack = [root];
   while (stack.length > 0) {
      const at = stack.pop();
      if (at === null || typeof at !== "object" || seen.has(at)) continue;
      seen.add(at);
      const node = at as Record<string, unknown>;
      if ([node.notes, node.blockNotes].some(holdsRule)) return true;
      if (node.node === "filteredExpr") {
         // `sum() { where: … }` filters a measure, not its source.
         stack.push(...Object.values(node.kids ?? {}));
         continue;
      }
      if (
         Array.isArray(node.filterList) &&
         node.filterList.length > 0 &&
         !STAGES.has(node.type)
      ) {
         return true;
      }
      for (const value of Object.values(node)) stack.push(value);
   }
   return false;
}

function holdsRule(notes: unknown): boolean {
   return (
      Array.isArray(notes) &&
      notes.some((note: { text?: unknown } | undefined) => {
         const text = note?.text;
         return (
            typeof text !== "string" ||
            governanceRouteOf(text) !== undefined ||
            publisherRouteOf(text.trim()) === "filter"
         );
      })
   );
}
