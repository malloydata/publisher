// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored source over an extract's reader fails the load
 * (`extract-reader-stored`).
 *
 * An extract's table is the only answer its readers get. A stored source
 * over one of them (`#(materialize)`, with or without `storage=`, a v1
 * `#@ persist` source, a `#(rollup)` or `#@ preaggregate` of a reader, a
 * persisted view or named query that reads one) would be a second, older
 * copy of the extract's rows, built and served by machinery that answers
 * live whenever its table is missing or stale: the never-live promise would
 * hold only while that copy happened to be fresh. Before this finding the
 * plan refused such a source as `upstream_unread` and called it "served
 * live", which was also untrue (it is served from the binding). It is a
 * modelling mistake on every deployment, not an environment limit, so it
 * fails the load like the other `extract-*` findings, naming each one.
 *
 * A source reads an extract when its compiled definition names the
 * extract's physical table anywhere: its own table, a join at any depth, or
 * the source a query-derived source or a rollup or view is built over
 * (Malloy inlines each of these in the compiled definition). The plan's own
 * record of the entry (its build SQL, or its refusal's message) is read too.
 *
 * Pure.
 */

import { codedLine } from "../annotation_reader";

/** The finding a stored source over an extract's reader fails the load with. */
export const EXTRACT_READER_STORED = "extract-reader-stored";

/** One table the plan holds or refused, as the finding reads it. */
export interface StoredSubject {
   /** The entry's name in the plan. */
   name: string;
   modelPath: string;
   /** The plan's origin for it (`materialize`, `persist`, `rollup`, `view`, …). */
   origin?: string;
   /** Whether it builds into a `storage=` destination. */
   storage?: boolean;
   /** The model-level definitions it is built over, by name. */
   definitions: readonly string[];
   /** The plan's own record of it, read for the physical names it holds. */
   record: unknown;
}

const ROUTE_OF: Record<string, string> = {
   materialize: "#(materialize)",
   persist: "#@ persist",
   rollup: "#(rollup)",
   view: "#@ persist (a persisted view)",
   query: "#@ persist (a persisted named query)",
};

/**
 * One load-failure line per subject that reads an extract: `bound` maps each
 * bound physical table (lower case) to the target it binds
 * (`credible.orders`), `contentsOf` a model's compiled definitions.
 */
export function extractReaderStoredLines(
   subjects: readonly StoredSubject[],
   contentsOf: (modelPath: string) => Record<string, unknown> | undefined,
   bound: ReadonlyMap<string, string>,
): string[] {
   if (bound.size === 0) return [];
   const lines: string[] = [];
   const seen = new Set<string>();
   for (const subject of subjects) {
      const contents = contentsOf(subject.modelPath) ?? {};
      const text = [
         JSON.stringify(subject.record ?? null),
         ...subject.definitions.map((n) => JSON.stringify(contents[n] ?? null)),
      ]
         .join("\n")
         .toLowerCase();
      const read = [...bound.entries()]
         .filter(([physical]) => text.includes(physical))
         .map(([, target]) => target);
      if (read.length === 0) continue;
      const key = `${subject.modelPath}\u0000${subject.name}`;
      if (seen.has(key)) continue;
      seen.add(key);
      const route = ROUTE_OF[subject.origin ?? ""] ?? "A stored source";
      const targets = [...new Set(read)].sort().join(", ");
      lines.push(
         codedLine(
            `${subject.modelPath}: ${route}${subject.storage ? " storage=" : ""} on "${subject.name}" ` +
               `stores a reader of the extract ${targets}, whose table is the only answer its readers get: ` +
               `a stored copy of it would be served past the extract's own freshness. ` +
               `Remove the annotation; the reader is answered from the extract`,
            EXTRACT_READER_STORED,
         ),
      );
   }
   return lines;
}
