// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a compiled query or source reaches: one walk over all that it carries. A
 * compiled source holds each source that it extends or joins as a struct (an import's
 * too), but not where an imported one was extended from: that is a saved step
 * (materialization/domain/saved_bases.ts).
 *
 * Read by the refusal provider (inputs/refusal.ts), by the check before a query runs
 * (query/model_serving.ts), and by the warning that must agree with that check
 * (materialization/plan/refuse_through_files.ts).
 *
 * Pure.
 */

import { isObj, type Obj } from "./sql_embeds";

/**
 * Every `sourceID` `root` reaches, by {@link walkStructs}: each struct's own and the one it refines
 * (`extends`, `referenceID`), the sources it joins at any depth, a
 * query-shaped source's query, and each source a `structRef` names.
 * Over-approximates, as whole-source refusal requires.
 */
export function sourceIDsReached(
   root: unknown,
   contents: Readonly<Record<string, unknown>> | undefined,
): Set<string> {
   const reached = new Set<string>();
   walkStructs(root, contents, (struct) => {
      // Its own, and the sources it refines (an extension's `extends`, a
      // rename's `referenceID`).
      for (const id of [struct.sourceID, struct.extends, struct.referenceID]) {
         if (typeof id === "string") reached.add(id);
      }
   });
   return reached;
}

/** Every compiled source `root` reaches, by the walk of {@link sourceIDsReached}. */
export function sourcesReached(
   root: unknown,
   contents: Readonly<Record<string, unknown>> | undefined,
): unknown[] {
   const reached: unknown[] = [];
   walkStructs(root, contents, (struct) => {
      if (Array.isArray(struct.fields) && isObj(struct.location)) {
         reached.push(struct);
      }
   });
   return reached;
}

/** Visit every object `root` reaches, and each source a `structRef` in it names. */
export function walkStructs(
   root: unknown,
   contents: Readonly<Record<string, unknown>> | undefined,
   visitStruct: (struct: Obj) => void,
   /** Whether a struct is read from its table: only what it adds is walked. */
   isTable: (struct: Obj) => boolean = () => false,
): void {
   const seen = new WeakSet<object>();
   // A stack, not recursion: an expression can nest deeper than a call stack
   // should, and none of it may go unread.
   const stack: unknown[] = [root];
   while (stack.length > 0) {
      const value = stack.pop();
      if (!isObj(value) || seen.has(value)) continue;
      seen.add(value);
      if (Array.isArray(value)) {
         for (const item of value) stack.push(item);
         continue;
      }
      const table = isTable(value);
      if (!table) visitStruct(value);
      const ref = value.structRef;
      if (typeof ref === "string" && contents) stack.push(contents[ref]);
      for (const [field, child] of Object.entries(value)) {
         if (field === "location" || field === "annotation") continue;
         if (table && (field === "query" || field === "selectSegments")) {
            continue;
         }
         if (isObj(child)) stack.push(child);
      }
   }
}
