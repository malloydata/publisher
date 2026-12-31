// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which strings a query's result depends on the order or the equality of,
 * for the check that a stored table answers as its source does
 * (`admission_lookup.ts` judges them, the router asks): every stored table
 * by whether its stored columns still compare as the source's do.
 *
 * Live compares the source column under its own collation. Under a
 * deterministic one (a Postgres `en_US` default, an ICU locale) equality is
 * byte equality, so grouping, counting distinct values
 * and equality hold on the copy, but ordering does not: an `order_by`, a
 * range comparison and a `min`/`max` of a string differ. Under a
 * nondeterministic one (a case- or accent-insensitive ICU collation, a
 * DuckDB `NOCASE` column) equality differs too.
 *
 * So the query's result reads are split by what they need:
 *
 * - `ordered`: a string the result's order or values depend on the order
 *   of. A stage's ordering, explicit or Malloy's default (written into the
 *   IR as the stage's `orderBy`: the first time or aggregate field
 *   descending, else the first field ascending), counted where it decides
 *   something: the last stage of the query or of a nest, a stage with a
 *   `limit`, and a stage whose window functions follow its order. A window
 *   function's own `order_by:`, `min`/`max`, `greatest`/`least`, a range
 *   comparison (`<`, `>`, `<=`, `>=`), and an aggregate function that is not
 *   known to ignore its argument's order.
 * - `grouped`: a string the result groups by or compares for equality: a
 *   `group_by:`, `count(x)`, `=`, `!=`, `in`, a pattern, a `pick`'s value
 *   against its `when:`s, a window's `partition_by:`, and a join's `on`.
 *
 * A string derived from a column (`lower`, `concat`, `pick`, a dimension)
 * compares under that column's collation, so the derived value's use is
 * read as a use of every column it reads. A condition (a `where:` or
 * `having:` term, a source's `where:`, a join's `on`) is judged by the gate
 * walk's rule (`string_uses.ts`) as well: one that compares a string by
 * anything but equality (`length(c) > 3`, `lower(c) = 'x'`, `c ~ 'b%'`,
 * `amt > 1 and c = 'x'`), or through a value computed from it, orders every
 * string it reads. A filtered measure's filter is judged by the query-filter
 * check (`queryFilterReadsOfQuery`) alone. Anything this cannot follow is
 * unresolved: the caller fails closed.
 *
 * The traversal is the one engine's (`read_walk.ts`), under the result policy.
 */

import type { QueryMaterializer } from "@malloydata/malloy";
import {
   readPreparedQuery,
   resolveStructRefSource,
} from "../../model/ir/prepared_query";
import { capabilitiesOf, type Capabilities } from "../domain/dialect";
import type { GateReads } from "./gate_reads_types";
import { gateReads, queryFilterReadsOfQuery } from "./gate_reads";
import { type Reads, RESULT_POLICY, ReadWalk } from "./read_walk";

/** The string reads a query's result depends on, split by what they need. */
export interface ResultReads {
   /** Strings whose order the result depends on: binary collations only. */
   readonly ordered: GateReads;
   /** Strings the result groups or compares by equality: deterministic ones too. */
   readonly grouped: GateReads;
   /** How the entry point's dialect reads a string column's collation. */
   readonly stringCollation: Capabilities["stringCollation"];
}

/** A {@link GateReads} of one class of the walk's reads. */
function readsOf(
   reads: Reads,
   unresolved: boolean,
   equalityOnly: boolean,
): GateReads {
   const keys = [...reads.paths.keys()];
   const entryPaths = keys.map((k) => reads.paths.get(k)!);
   const livePaths = keys
      .filter((k) => reads.live.get(k) === true)
      .map((k) => reads.paths.get(k)!);
   return {
      names: new Set(entryPaths.flat()),
      columns: keys.map((k) => [...(reads.names.get(k) ?? [])]),
      columnHeld: keys.map((k) => [...(reads.held.get(k) ?? [])]),
      columnUpstreams: keys.map((k) => reads.upstreams.get(k)),
      ...(reads.elsewhereColumns.size > 0
         ? {
              elsewhereColumns: [...reads.elsewhereColumns.values()].map(
                 (c) => ({
                    names: [...c.names],
                    held: [...c.held],
                    upstream: c.upstream,
                    ...(c.plain ? { plain: true as const } : {}),
                 }),
              ),
           }
         : {}),
      ...(livePaths.length > 0 ? { livePaths } : {}),
      unresolved,
      scoped: false,
      gated: false,
      equalityOnly,
      entryPaths,
      entryPathsComplete: !reads.elsewhere,
      comparesNoString: reads.empty && !unresolved,
      comparesOnlyColumns: !reads.literal,
      ...(reads.same.length > 0 ? { sameCollation: reads.same } : {}),
   };
}

/**
 * What the result of a compiled query (the author's) depends on the order or
 * the equality of strings for, from stage `fromStage` on, or undefined when
 * it cannot be read. `orderOnly` names a stage whose rows a stored result
 * already holds (a persisted view's or named query's own last stage), whose
 * ordering alone is applied again when the table is read. `stored` names
 * (by `sourceID`) the sources whose tables the answer reads.
 */
export async function resultReadsOfQuery(
   runnable: QueryMaterializer,
   stored: ReadonlySet<string>,
   options: {
      fromStage: number;
      orderOnly?: number;
      /**
       * Every source, by ID, whose table the answer reads: `stored`, and a
       * rollup's base. Only `ReadWalk.knownLive` reads it; absent,
       * `stored`.
       */
      storedSources?: ReadonlySet<string>;
      /**
       * The stored upstreams, by ID, whose tables the answer's tables were
       * built over (their `builtFrom`): a column's `upstream` may resolve to
       * one of these too. Changes nothing else the walk reads.
       */
      upstreams?: ReadonlySet<string>;
   },
): Promise<ResultReads | undefined> {
   try {
      const prepared = await readPreparedQuery(runnable);
      if (
         !Array.isArray(prepared.pipeline) ||
         prepared.modelDef === undefined
      ) {
         return undefined;
      }
      const named = resolveStructRefSource(
         prepared.structRef as never,
         prepared.modelDef as never,
      ) as { dialect?: unknown } | undefined;
      // A composite reads the member the compile resolved to.
      const resolved = prepared.compositeResolvedSourceDef;
      const entry =
         resolved !== null && typeof resolved === "object" ? resolved : named;
      if (entry === undefined) return undefined;
      const walk = new ReadWalk(prepared.modelDef, RESULT_POLICY, stored, {
         storedSources: options.storedSources ?? stored,
         ...(options.upstreams === undefined
            ? {}
            : { upstreams: options.upstreams }),
      });
      // A query-shaped entry point's own query, which every answer reads.
      walk.inner(entry);
      walk.pipeline(
         prepared.pipeline,
         { kind: "source", source: entry, prefix: [], entry: true },
         {
            fromStage: Math.max(0, options.fromStage),
            ...(options.orderOnly !== undefined && options.orderOnly >= 0
               ? { orderOnly: options.orderOnly }
               : {}),
         },
      );
      const dialect = named?.dialect;
      return {
         ordered: readsOf(walk.ordered, walk.unresolved, false),
         grouped: readsOf(walk.grouped, walk.unresolved, true),
         stringCollation: capabilitiesOf(
            typeof dialect === "string" ? dialect : "",
         ).stringCollation,
      };
   } catch {
      return undefined;
   }
}

/**
 * Whether the answer of a compiled query (the author's), all of it computed
 * from its source's rows, depends on how a string compares: what a build
 * computed (a stored view's stages, a stored source's own query, their
 * filters) counts as the query's own. A gate does not: no build applies one.
 * True for what cannot be read.
 */
export async function comparesAString(
   runnable: QueryMaterializer,
): Promise<boolean> {
   const none: ReadonlySet<string> = new Set();
   const result = await resultReadsOfQuery(runnable, none, { fromStage: 0 });
   const filters = await queryFilterReadsOfQuery(runnable, none, {
      fromStage: 0,
      namedMeasures: true,
   });
   if (!result || !filters) return true;
   const { modelDef, structRef } = await readPreparedQuery(runnable);
   const scope = gateReads(
      resolveStructRefSource(structRef as never, modelDef as never),
      [],
      modelDef,
   );
   return [result.ordered, result.grouped, filters, scope].some(
      (reads) => reads.unresolved || !reads.comparesNoString,
   );
}
