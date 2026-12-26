// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The files in a modelDef's `dependencies` tree (`{url: subtree}`) in the
 * order a compile with no cache reads them. Malloy asks for all of a file's
 * unread imports at once, then steps into each import in turn and finishes
 * its whole subtree before the next (`ImportsAndTablesStep` in
 * `lang/parse-malloy`): a pre-order walk that lists a node's imports before
 * descending into them, reading each URL and descending into each file once.
 * This models Malloy's internals; the pool and load-shapes specs pin it
 * against real loads.
 */
export function importReadOrder(tree: unknown): string[] {
   const order: string[] = [];
   const seen = new Set<string>();
   const descended = new Set<string>();
   const visit = (node: unknown): void => {
      if (!node || typeof node !== "object") return;
      const entries = Object.entries(node as Record<string, unknown>);
      for (const [url] of entries) {
         if (!seen.has(url)) {
            seen.add(url);
            order.push(url);
         }
      }
      for (const [url, sub] of entries) {
         if (descended.has(url)) continue;
         descended.add(url);
         visit(sub);
      }
   };
   visit(tree);
   return order;
}
