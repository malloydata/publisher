// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `sourceColumnReads`: the upstream columns one compiled source reads, the
 * columns a stored table's address folds the types of
 * (docs/addressing-design.md §1.2). Read from the compiled model, never from
 * emitted SQL, so a release that changes only the SQL's shape moves nothing,
 * and a column added or dropped beside the ones read moves nothing either.
 *
 * Each input is a table, a `virtual()` handle or a `.sql()` source the
 * source reads, through its joins and the sources it extends, with the
 * columns of it read:
 *
 * - every column some field, filter, join, key or view of the source reaches,
 *   as a build of it stores every field (governance/ir/column_reads.ts);
 * - `all` where the walk cannot attribute a read to columns (raw SQL, a
 *   `%{}` embed, a field that reaches itself): the fold then covers every
 *   column of that input;
 * - `all` for a `.sql()` read: the fold covers its whole output schema.
 *
 * Field usage is Malloy's, so a Malloy release that refines it moves the
 * address; that is an epoch bump (§2).
 *
 * Computed, not used yet: the address reads it from the flip on.
 */

/** How an input is read: a table path, a `virtual()` handle, or an `.sql()` source. */
export type ReadKind = "table" | "virtual" | "sql";

/**
 * The IR walk that finds a source's reads (governance/ir/column_reads.ts's
 * `ColumnReads`), passed in by the caller so this module imports nothing
 * above it.
 */
export interface SourceReadWalker {
   addSource(modelDef: unknown, name: string): void;
   readonly inputs: ReadonlyMap<
      string,
      {
         connectionName: string;
         kind: ReadKind;
         handle: string;
         columns: ReadonlySet<string> | "all";
      }
   >;
}

/** One input a source reads, and the columns of it the fold covers. */
export interface SourceColumnRead {
   connectionName: string;
   kind: ReadKind;
   /** The table path, the `virtual()` handle, or `sql:<name>` for a `.sql()` read. */
   handle: string;
   /** Sorted; `all` for every column of the input. */
   columns: readonly string[] | "all";
}

/**
 * The inputs source `sourceName` of compiled model `modelDef` reads, each
 * with its columns, in a fixed order (connection, kind, handle). `walker` is
 * a fresh walk (`new ColumnReads()`).
 */
export function sourceColumnReads(
   walker: SourceReadWalker,
   modelDef: unknown,
   sourceName: string,
): SourceColumnRead[] {
   walker.addSource(modelDef, sourceName);
   return [...walker.inputs.values()]
      .map((read) => ({
         key: JSON.stringify([read.connectionName, read.kind, read.handle]),
         read: {
            connectionName: read.connectionName,
            kind: read.kind,
            handle: read.handle,
            columns:
               read.columns === "all"
                  ? ("all" as const)
                  : [...read.columns].sort(),
         },
      }))
      .sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0))
      .map(({ read }) => read);
}
