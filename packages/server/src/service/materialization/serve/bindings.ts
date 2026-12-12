// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How serving reads a bound stored table: its quoted path, the virtual map a
 * compile resolves virtual sources through, whether generated SQL reads a
 * table (and, failing closed, which tables an answer is judged to read for its
 * gates), and whether a source opts out of serving from its table
 * (`#@ -persist`).
 *
 * Read by the served copy and the rollup and view legs.
 *
 * Pure.
 */

import { routeDeletesKey } from "../../annotation_reader";
import type { Binding } from "../domain/binding";
import type { DerivedSourceDef } from "../text/author_model";

/**
 * Whether a source opts out of the pre-built table with `#@ -persist`.
 *
 * Read from the source's OWN notes, block and line, as Malloy merges the `@`
 * route (`#@ name="t" -persist` deletes it too), not the `persistent` flag,
 * which is also false for a source that never inherited `#@ persist`.
 */
export function optsOutOfPersist(def: DerivedSourceDef): boolean {
   const { blockNotes = [], notes = [] } = (def.annotations ?? {}) as {
      blockNotes?: { text?: unknown }[];
      notes?: { text?: unknown }[];
   };
   return routeDeletesKey(
      [...blockNotes, ...notes].flatMap((note) =>
         typeof note?.text === "string" ? [note.text] : [],
      ),
      "@",
      "persist",
   );
}

/**
 * Whether `sql` reads the table at `tablePath` (as its binding
 * spells it): the path right after a `FROM` or `JOIN`, and not followed by
 * more of a name. A bare substring test is not enough: a database table's
 * path is often one quoted name (`"orders"`), which a result column of the
 * same name (`AS "orders"`) also spells.
 */
export function sqlReadsTable(sql: string, tablePath: string): boolean {
   return sqlTableReads(sql, tablePath) > 0;
}

/** How many times `sql` reads the table at `tablePath` ({@link sqlReadsTable}). */
export function sqlTableReads(sql: string, tablePath: string): number {
   const path = tablePath.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
   return (
      sql.match(
         new RegExp(`\\b(?:FROM|JOIN)\\s+${path}(?![\\w$".\x60])`, "gi"),
      ) ?? []
   ).length;
}

/**
 * Assemble the per-call `virtualMap` (`connectionName -> handle -> table
 * path`). Core pastes each path verbatim: a binding's path is already
 * canonical for its own connection's dialect.
 */
export function buildVirtualMap(
   bindings: Binding[],
): Map<string, Map<string, string>> {
   const map = new Map<string, Map<string, string>>();
   for (const b of bindings) {
      let inner = map.get(b.connectionName);
      if (!inner) {
         inner = new Map<string, string>();
         map.set(b.connectionName, inner);
      }
      inner.set(b.virtualHandle, b.tablePath);
   }
   return map;
}
