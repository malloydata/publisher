// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The queries that a database is asked about to learn how a source compares its
 * strings: each selects the source's string fields. They are described, never run.
 */

import {
   EMPTY_BUILD_MANIFEST,
   type QueryMaterializer,
} from "@malloydata/malloy";
import { identifier } from "../../core/malloy_text";
import { compileFacts, type ProbeSql } from "../../model/compile_facts";

/** What the probes of a source are compiled with. */
export interface ProbeCompiles {
   /** Compiles a query in the model as it serves (`Model.authorQueryLoader`). */
   readonly load: (query: string) => QueryMaterializer;
   /** A value for each given that has no default. */
   readonly givens?: Record<string, unknown>;
   /** Whether a compile's failure says nothing of the source, so it is thrown. */
   readonly mustThrow?: (error: unknown) => boolean;
}

/**
 * The probe compiles of a source's fields: one selecting every field, and,
 * only when that one fails, one per field, in the fields' order.
 */
export function probeQueries(
   args: ProbeCompiles,
   sourceName: string,
   leaves: readonly { readonly path: readonly string[] }[],
   /** Read as Postgres's probe reads it: with its final stage taken off. */
   unfinalized: boolean,
): Promise<{ probe: ProbeSql; column: string }[] | undefined>[] {
   const compile = async (
      chosen: readonly { readonly path: readonly string[] }[],
   ): Promise<{ probe: ProbeSql; column: string }[] | undefined> => {
      const dims = chosen
         .map(
            (l, i) =>
               `gate_probe_value__${i} is ${l.path.map((p) => identifier(p)).join(".")}`,
         )
         .join(", ");
      const select = chosen
         .map((_, i) => `probe_value_${i} is gate_probe_value__${i}`)
         .join(", ");
      try {
         // An inspection: only the warehouse's collation of each column
         // leaves (readMetadata), never a value of it.
         const facts = await compileFacts(
            args.load(
               `run: ${identifier(sourceName)} extend { dimension: ${dims} } -> { select: ${select}; limit: 1 }`,
            ),
            {
               ...(args.givens ? { givens: args.givens } : {}),
               buildManifest: EMPTY_BUILD_MANIFEST,
            } as never,
         );
         const probe = facts.probe({ unfinalized });
         return chosen.map((_, i) => ({
            probe,
            column: `probe_value_${i}`,
         }));
      } catch (error) {
         if (args.mustThrow?.(error)) throw error;
         return undefined;
      }
   };
   const all = compile(leaves);
   const each = leaves.map(async (leaf) =>
      (await all) === undefined ? compile([leaf]) : undefined,
   );
   return [all, ...each];
}
