// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The tables a connection answered at another path than the one a compile
 * asked for (docs/inputs.md, §4). Pure.
 */

/** A table answered at another path than the one asked. */
export interface Answered<S> {
   asked: string;
   answered: string;
   schema: S;
   extractTarget: boolean;
}

/**
 * Each table `schemas` answers at another path than `requested` asked:
 * the path it was answered at, which is the path its readers compile to,
 * and whether that is an extract's target, answered at one of the
 * connection's `extractAddresses` (lower case), which the extract binder
 * holds to its own state. Every other one (a DuckLake table read under its
 * catalog, `lake.<path>`, or a table a managed connection moves to its
 * destination) is named for what its reader asked (`<connection>:<path>`),
 * exactly as a target is, and is an input like any other.
 */
export function answeredElsewhere<S extends { tablePath?: unknown }>(
   requested: Record<string, string>,
   schemas: Record<string, S>,
   extractAddresses: ReadonlySet<string>,
): Answered<S>[] {
   const out: Answered<S>[] = [];
   for (const [key, schema] of Object.entries(schemas)) {
      const asked = requested[key];
      const answered = schema?.tablePath;
      if (
         asked === undefined ||
         typeof answered !== "string" ||
         answered === asked
      ) {
         continue;
      }
      out.push({
         asked,
         answered,
         schema,
         extractTarget: extractAddresses.has(answered.toLowerCase()),
      });
   }
   return out;
}
