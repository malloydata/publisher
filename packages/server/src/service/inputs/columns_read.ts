// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The columns that the sources of a compiled query read of its inputs, from
 * its compiled form alone. A source that a caller may query reads every column
 * it still shows, used by the query or not; one that only the package's own
 * text names reads what that text uses.
 */

import {
   createEventLoopYielder,
   type EventLoopYielder,
} from "../core/event_loop_yield";
import { ColumnReads, readKey } from "../model/ir/column_reads";
import type { InputContract } from "./contract";
import { type CompiledQuery, sourcesNamed } from "./refusal";

type Def = { type?: unknown; structRef?: unknown; as?: string; name?: string };

/** An input with only the columns that the sources read; the input itself where each counts. */
export type AsRead = (input: InputContract) => InputContract;

/** What the sources of `compiled` read. */
export async function readsOf(
   { query, contents }: Pick<CompiledQuery, "query" | "contents">,
   /** Whether a caller may query the source of this name. */
   isPublished: (name: string) => boolean,
   yielder: EventLoopYielder = createEventLoopYielder(),
): Promise<ColumnReads> {
   const roots = (Array.isArray(query) ? query : [query]).filter(
      (root): root is Def => typeof root === "object" && root !== null,
   );
   const isQuery = ({ type, structRef }: Def) =>
      type === "query" || structRef !== undefined;
   const named = sourcesNamed(query, contents);
   for (const { structRef } of roots) {
      // It stands in the query itself, by a name that the model has.
      const { as, name = "" } = (structRef ?? {}) as Def;
      if (contents?.[as ?? name]) named.add(as ?? name);
   }
   // What a build stores: no name of a definition holds a space first.
   const stored = roots
      .filter((root) => !isQuery(root))
      .map((root, i) => [` ${i}`, root] as const);
   const reads = new ColumnReads();
   await reads.addModelInTurns(
      {
         contents: Object.fromEntries([
            ...[...named].map((name) => [name, contents?.[name]] as const),
            ...stored,
         ]),
         queryList: roots.filter(isQuery),
      },
      {
         surface: new Set([
            ...[...named].filter(isPublished),
            ...stored.map(([name]) => name),
         ]),
      },
      yielder,
   );
   return reads;
}

/** {@link AsRead} by `reads`. Of a SQL text and of a declared type every column counts. */
export const asReadIn =
   (reads: ColumnReads): AsRead =>
   (input) => {
      const { connectionName, handle, kind, columns } = input;
      const read = reads.inputs.get(readKey(connectionName, kind, handle));
      if (kind !== "table" || !read || read.columns === "all") return input;
      const names = new Set([...read.columns].map((c) => c.toLowerCase()));
      const kept = columns.filter(({ name }) => names.has(name.toLowerCase()));
      return kept.length < columns.length ? { ...input, columns: kept } : input;
   };
