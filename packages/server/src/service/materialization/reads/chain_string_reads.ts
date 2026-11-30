// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The strings a `storage=` build over its upstreams' stored tables compares
 * ({@link StringReads}), read at plan from the author's compile: a pure walk
 * of the build's query, which no query or run changes. The plan records
 * them; the build judges them against the upstreams' recorded contracts
 * (`domain/string_reads.ts`), never by probing a collation.
 */

import type { QueryMaterializer } from "@malloydata/malloy";
import { quotedIdentifier, quotedPath } from "../../malloy_text";
import type { ChainStringReadsRequest } from "../domain/chain_build";
import {
   type StringRead,
   type StringReads,
   unreadableStringsRefusal,
} from "../domain/string_reads";
import { queryFilterReadsOfQuery } from "./gate_reads";
import type { GateReads } from "./gate_reads_types";
import { chainBuildBaseOf, chainBuildReadsOfQuery } from "./result_reads";

/** The refusal of a downstream whose query's base has no name of its own. */
export const UNNAMED_BASE =
   "the base its strings are read on is not named (its query runs on an " +
   "inline `extend` or an unnamed query); declare that base as a source of " +
   "its own and build this one over it by name";

/**
 * The refusal of a `.sql()` downstream: its SQL is text, so no walk reads
 * what it compares, and a build stacking it on its upstreams' tables cannot
 * be judged as comparing them as live does.
 */
export const SQL_SOURCE =
   "a `.sql()` source's compared strings cannot be read through its " +
   "upstreams' tables: its SQL is text, which no walk reads; write it as a " +
   "Malloy query over its upstreams, or drop storage= here and on the " +
   "upstreams it reads so the chain builds in the warehouse";

/**
 * The refusal of a downstream over an inline `extend` that declares raw
 * SQL: no build over a stored table carries it, named base or not.
 */
export const INLINE_RAW_SQL =
   "its inline `extend` declares raw SQL (a `sql_` function or a " +
   "`name!(…)` call), in a field, a filter or a join, or in a source such " +
   "a join joins, which no build over a stored table carries, whatever " +
   "its base is named; write it in Malloy instead";

/**
 * The refusal of a downstream over an inline `extend` that reads a string
 * (`name`) through a join it declares to a source not stored in the
 * downstream's destination: stored nowhere, in another destination, or in
 * its own warehouse.
 */
export function inlineUnstoredJoin(name: string): string {
   return (
      `it reads '${name}' through a join its inline \`extend\` declares ` +
      `to a source not stored in this downstream's destination, which no ` +
      `table there can stand in for; join a source stored in the same ` +
      `destination instead`
   );
}

/**
 * What the build `request` names compares, read in the model `load`
 * compiles queries in: a query-shaped source's own query over its base, a
 * rollup's grouping of its base by its grain with its measures, or a view's
 * or named query's `run:`. Each is read with the upstreams `stored` names
 * (by sourceID) as the tables it reads.
 */
export async function chainBuildStringReads(
   load: (query: string) => QueryMaterializer,
   request: ChainStringReadsRequest,
): Promise<StringReads> {
   const stored = new Set(request.stored);
   let runnable: QueryMaterializer;
   let downstream: string | undefined;
   let inline = false;
   if ("run" in request) {
      runnable = load(request.run);
   } else {
      const { rollup } = request;
      let base = rollup?.baseName;
      if (rollup === undefined) {
         downstream = request.downstream;
         const found = await chainBuildBaseOf(
            load(`run: ${quotedIdentifier(downstream)} -> { select: * }`),
            downstream,
         );
         if (found && "rawSql" in found) return { refused: INLINE_RAW_SQL };
         if (found && "sqlSource" in found) return { refused: SQL_SOURCE };
         base = found?.name;
         inline = found?.inline ?? false;
      }
      // An unnamed query, a base more than one name declares, or an inline
      // `extend` whose declarations cannot be traced to its base's columns,
      // has no base to read it on; naming that base is the author's fix.
      if (base === undefined) return { refused: UNNAMED_BASE };
      const clauses: string[] = [];
      if (rollup && rollup.grain.length > 0) {
         clauses.push(`group_by: ${rollup.grain.map(quotedPath).join(", ")}`);
      }
      clauses.push(
         rollup
            ? `aggregate: ${rollup.measures.map(quotedPath).join(", ")}`
            : "select: *",
      );
      runnable = load(
         `run: ${quotedIdentifier(base)} -> { ${clauses.join("; ")} }`,
      );
   }
   const reads = await chainBuildReadsOfQuery(
      runnable,
      stored,
      downstream,
      inline,
   );
   // Over an inline `extend`, a read not followed to a stored upstream's
   // column fails closed, refused as an unnamed base is: naming the base
   // is still the author's fix.
   const refuse = (why: string): StringReads => ({
      refused: inline ? UNNAMED_BASE : why,
   });
   if (reads === undefined)
      return refuse(
         unreadableStringsRefusal(
            "the strings it compares could not be read from its query",
         ),
      );
   // What its stages' filters compare: a `where:`, a `having:`, a filtered
   // measure's own or one it names.
   const filters = await queryFilterReadsOfQuery(runnable, stored, {
      fromStage: 0,
      namedMeasures: true,
      pipeline: reads.stages,
      ...(inline ? { source: reads.entry } : {}),
   });
   if (filters === undefined)
      return refuse(
         unreadableStringsRefusal(
            "the strings its filters compare could not be read from its query",
         ),
      );
   const out: StringRead[] = [];
   for (const [gate, need] of [
      [reads.ordered, "exact"],
      [reads.grouped, "equality"],
      [filters, filters.equalityOnly ? "equality" : "exact"],
   ] as const) {
      const judged = readsOf(gate, need);
      if (judged === undefined)
         return refuse(
            unreadableStringsRefusal(
               "a string it compares could not be followed to a column of " +
                  "an upstream's table",
            ),
         );
      out.push(...judged);
   }
   const unstored = inline
      ? out.find((r) => r.upstream === undefined)
      : undefined;
   if (unstored !== undefined) {
      return {
         refused: inlineUnstoredJoin(
            unstored.names[unstored.names.length - 1] ?? "?",
         ),
      };
   }
   return { reads: out };
}

/** One walk's reads at `need`, or undefined when one could not be followed. */
function readsOf(
   reads: GateReads,
   need: StringRead["need"],
): StringRead[] | undefined {
   if (reads.unresolved) return undefined;
   if (reads.comparesNoString) return [];
   // Each read is judged against its own upstream's contract: one not
   // followed to a stored upstream refuses there.
   return [
      ...reads.columns.map((names, i) => {
         const held = reads.columnHeld?.[i];
         return {
            upstream: reads.columnUpstreams?.[i],
            names: [...names],
            ...(held ? { held: [...held] } : {}),
            need,
         };
      }),
      // A read through a query computed when the tables are read (an inner
      // query's base): its column is compared by the build all the same.
      ...(reads.elsewhereColumns ?? []).map((c) => ({
         upstream: c.upstream,
         names: [...c.names],
         ...(c.held ? { held: [...c.held] } : {}),
         need,
      })),
   ];
}
