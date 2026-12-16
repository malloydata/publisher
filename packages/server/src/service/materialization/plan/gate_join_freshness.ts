// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table read past a row-level gate whose field reads through a join
 * the table bakes in: the table holds the joined value as of its build, so a
 * change in the joined source (a carrier moved to another region) reaches
 * the gate only when the table is rebuilt. A freshness bound limits that
 * (`freshness.max`, else twice `freshness.window`; domain/freshness.ts): past
 * it the table is not read, and the source answers live or is refused, by
 * its fallback. Without one the load warns, and the package still loads.
 *
 * A table bakes a join in two ways:
 *
 * - `inline=` on `#(materialize)`: an inlined join_one's fields, and the
 *   dimensions that read one hop through it, are stored columns, and an
 *   inlined join_many is stored as a pair table; the served copy answers the
 *   join from them. A gate that reads such a join, by a dotted path
 *   (`carriers.region`) or through a dimension (`region is carriers.region`,
 *   or `r2 is upper(region)` over one), reads the stored value. A join the
 *   table does not inline is read live at every query, so a gate through it
 *   is never stale.
 * - a query upstream: a column a query-shaped source computed through a join
 *   (`q is f -> { select: region is carriers.region }`), on the table's
 *   source or a source it extends, is the query's output as of the build.
 *   This holds for a v1 `#@ persist` as for a `#(materialize)` table.
 *
 * Every database table plan admitted is judged
 * (`databaseSourceEligibility`): plan never builds a table over a gated
 * source that cannot be read past that source's own gate, so an admitted
 * one is read past it. A rollup and a persisted view's or query's table are
 * left out: none is read past such a gate today.
 */

import { parseSourceID } from "../../source_identity";
import type { ModelDef, SourceDef } from "@malloydata/malloy";
import type { components } from "../../../api";
import { collectEntryPointGates } from "../../gate_classification";
import { fieldNameReads } from "../../governance/ir/source_graph";
import { malloyPaths } from "../../query_text";
import type { DatabaseSourceEligibility } from "../domain/package_plan";
import {
   isPersistedResultSourceID,
   type MaterializePlan,
} from "../domain/table_plans";
import type { BuildPlan } from "../domain/types";
import type { FieldJoinReads, SourceMap } from "../text/source_map";
import {
   declaredFreshnessFacts,
   freshnessBoundSeconds,
   type DeclaredFreshness,
} from "../domain/freshness";

type ApiPackageWarning = NonNullable<
   components["schemas"]["Package"]["warnings"]
>[number];

export const GATE_FIELD_THROUGH_JOIN_NO_FRESHNESS_CODE =
   "gate-field-through-join-no-freshness";

interface GateField {
   name?: unknown;
   as?: unknown;
   type?: unknown;
   e?: unknown;
   join?: unknown;
   expressionType?: unknown;
}

const fieldNameOf = (f: GateField): string | undefined =>
   typeof f.as === "string"
      ? f.as
      : typeof f.name === "string"
        ? f.name
        : undefined;

const isJoinField = (f: GateField | undefined): boolean =>
   f?.join === "one" || f?.join === "many" || f?.join === "cross";

const isDimensionField = (f: GateField): boolean =>
   !isJoinField(f) &&
   f.type !== "turtle" &&
   f.expressionType !== "aggregate" &&
   f.expressionType !== "ungrouped_aggregate" &&
   f.expressionType !== "analytic";

/**
 * One admitted database table: the author's source, the joins it inlines,
 * and the freshness its table is stamped with, as the plan carries it (the
 * effective declaration, folded across every source sharing the table).
 */
interface AdmittedTable {
   sourceID: string;
   inline: readonly string[];
   freshness: DeclaredFreshness | null | undefined;
   /** The declaration's own `freshness.max`, in seconds. */
   freshnessMaxSeconds: number | undefined;
}

/**
 * The database tables plan admitted: a `#(materialize)` table under the
 * source it materializes, with its `inline=`; a v1 `#@ persist` source as
 * itself, inlining nothing. A rollup and a persisted view's or query's table
 * are left out.
 */
function admittedDatabaseTables(
   eligibility: DatabaseSourceEligibility | undefined,
   plan: BuildPlan | null,
   materializePlans: Readonly<Record<string, MaterializePlan>>,
): AdmittedTable[] {
   const out: AdmittedTable[] = [];
   for (const [id, source] of Object.entries(plan?.sources ?? {})) {
      if (source.preaggregate || isPersistedResultSourceID(id)) continue;
      const storage = source.annotationFields?.storage;
      if (typeof storage === "string" && storage.trim()) continue;
      if (!eligibility?.eligibleEntityIds.has(source.sourceEntityId)) continue;
      const materialized = materializePlans[id];
      out.push({
         sourceID: materialized?.sourceID ?? id,
         inline: materialized?.inline ?? [],
         freshness: source.freshness as DeclaredFreshness | null | undefined,
         freshnessMaxSeconds: source.freshnessMaxSeconds,
      });
   }
   return out;
}

/**
 * The fields the row-level gates of declaration `sourceID` read through a
 * join its table bakes in (see the file comment), walked as the governor
 * walks the gates (`collectEntryPointGates`: own, inherited, a derivation's
 * base): a dotted path through an inlined join under its path, a dimension
 * under its name. `inline` is the table's `inline=`. Empty for an ungated
 * source, and for a gate the walk cannot read, which no table is read past.
 */
export function gateFieldsBakedThroughJoin(
   map: SourceMap,
   sourceID: string,
   inline: readonly string[],
): string[] {
   const node = map.node(sourceID);
   if (!node) return [];
   const def = node.def as { fields?: unknown[] };
   let entries: ReturnType<typeof collectEntryPointGates>;
   try {
      entries = collectEntryPointGates(
         def as unknown as SourceDef,
         map.model() as ModelDef,
         new Set(),
         true,
      );
   } catch {
      return [];
   }
   const byName = new Map<string, GateField>();
   for (const f of (def.fields ?? []) as GateField[]) {
      const n = fieldNameOf(f);
      if (n !== undefined) byName.set(n, f);
   }
   const joinUsage = map.fieldJoinsOf(sourceID);
   const inlined = inline.map((entry) => entry.split("."));
   // A join path (`["items", "options"]`) the table stores: a prefix of an
   // `inline=` entry.
   const stored = (joins: readonly string[]): boolean =>
      inlined.some(
         (entry) =>
            joins.length <= entry.length &&
            joins.every((j, i) => j === entry[i]),
      );
   // A dimension that reads one hop through an inlined join is stored, or
   // computed at read from the join's stored columns; one that reaches past
   // the join (two hops) keeps the join live in the served copy.
   const readsStored = (reads: FieldJoinReads | undefined): boolean =>
      reads === undefined
         ? inlined.length > 0
         : !reads.nested && [...reads.joins].some((j) => stored([j]));

   const memo = new Map<string, boolean>();
   const baked = (name: string): boolean => {
      const known = memo.get(name);
      if (known !== undefined) return known;
      memo.set(name, false);
      const f = byName.get(name);
      let result = false;
      if (f && isDimensionField(f)) {
         if (f.e === undefined) {
            result = map.columnComputedThroughJoin(sourceID, name);
         } else {
            result =
               readsStored(joinUsage.get(name)) ||
               (fieldNameReads(f) ?? []).some(
                  (read) => read !== name && baked(read),
               );
         }
      }
      memo.set(name, result);
      return result;
   };

   const through = new Set<string>();
   for (const entry of entries) {
      for (const expr of entry.exprs) {
         for (const path of malloyPaths(expr)) {
            if (path.length > 1 && isJoinField(byName.get(path[0]))) {
               if (stored(path.slice(0, -1))) through.add(path.join("."));
            } else if (baked(path[0])) {
               through.add(path[0]);
            }
         }
      }
   }
   return [...through].sort();
}

/**
 * One warning per database table read past a gate whose field reads through
 * a join the table bakes in, with no freshness bound.
 * `maps` are the package's models, each with its source map; a source is
 * judged in the first model that declares it.
 */
export function gateJoinFreshnessWarnings(
   eligibility: DatabaseSourceEligibility | undefined,
   plan: BuildPlan | null,
   materializePlans: Readonly<Record<string, MaterializePlan>>,
   maps: readonly (readonly [modelPath: string, map: SourceMap])[],
): ApiPackageWarning[] {
   const warnings: ApiPackageWarning[] = [];
   const seen = new Set<string>();
   for (const {
      sourceID,
      inline,
      freshness,
      freshnessMaxSeconds,
   } of admittedDatabaseTables(eligibility, plan, materializePlans)) {
      if (seen.has(sourceID)) continue;
      seen.add(sourceID);
      const found = maps.find(([, map]) => map.node(sourceID) !== undefined);
      if (!found) continue;
      const [modelPath, map] = found;
      const node = map.node(sourceID)!;
      // A bound limits the staleness whatever the fallback: past it the
      // table is not read (it answers live, or is refused).
      const declared = declaredFreshnessFacts(freshness);
      const bound = freshnessBoundSeconds({
         freshnessWindowSeconds: declared?.freshnessWindowSeconds,
         freshnessMaxSeconds:
            declared?.freshnessMaxSeconds ?? freshnessMaxSeconds,
      });
      if (bound !== undefined) continue;
      const fields = gateFieldsBakedThroughJoin(map, sourceID, inline);
      if (fields.length === 0) continue;
      const name = node.name ?? parseSourceID(sourceID)?.name ?? sourceID;
      warnings.push({
         model: modelPath,
         subject: name,
         code: GATE_FIELD_THROUGH_JOIN_NO_FRESHNESS_CODE,
         severity: "warn",
         message:
            `\`${name}\` is answered from its stored table past its row-level ` +
            `gate, and the gate reads ${fields.map((f) => `\`${f}\``).join(", ")}, ` +
            `whose value the table stores through a join (an inline= join, or ` +
            `a query that computed it): the table holds the joined value as ` +
            `of its last build, so a change in the joined source reaches the ` +
            `gate only when the table is rebuilt. Declare ` +
            `freshness.max="<how stale it may be>" (or a freshness.window, ` +
            `whose bound is twice the window) on its materialization, so a ` +
            `table past that bound is not read: the source answers live, or ` +
            `is refused under freshness.fallback="refuse".`,
      });
   }
   return warnings;
}
