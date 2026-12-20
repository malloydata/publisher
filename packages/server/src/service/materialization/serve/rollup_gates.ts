// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Rollup gate proofs: whether a rollup variant may answer a query whose entry
 * point carries a gate (`#(authorize)`, `#(access_filter)`) or re-applies a
 * given-reading `where:`, for the rollup leg (rollup_variants.ts).
 *
 * Each check is pure over the compiled IR and the plan: it returns or throws
 * a `ROW_LEVEL_GATE` decline ({@link LegDecline}), never compiles or reads a
 * table.
 */

import { activeName } from "../../governance/ir/fields";
import type { SourceDelta } from "../../governance/ir/source_graph";
import type { queryShapeOf } from "./query_path";
import {
   enforcedGatesOf,
   type EnforcedGates,
} from "../../governance/access_record";
import { givenWhereCodes } from "../../governance/ir/compiled_model";
import {
   readPreparedQuery,
   resolveStructRefSource,
} from "../../governance/ir/prepared_query";
import { sameGateSet } from "../../governance/query_governor";
import { malloyIdentifiers } from "../../query_text";
import { LegDecline } from "../domain/leg_decline";
import type { RollupVariantPlan } from "../domain/table_plans";
import { entryGates, gateIdentifiers } from "../reads/gate_reads";
import type { ModelDef } from "@malloydata/malloy";

/**
 * The first name an entry-point gate reads that is a stored column the
 * rollup leaves out, or undefined. A name is any identifier in a gate's text
 * (`big = $TENANT` reads `big`), matched without case; a given or keyword
 * that happens to share a column's name only declines more often.
 *
 * The rollup counterpart of the served copy's check that a gate's columns
 * are kept (`checkGateColumnsKept`).
 */
export function gateReadsLeftOut(
   gates: EnforcedGates,
   leftOut: readonly string[],
): string | undefined {
   if (leftOut.length === 0) return undefined;
   const out = new Set(leftOut.map((c) => c.toLowerCase()));
   return gateIdentifiers([...gates.authorize, ...gates.accessFilter]).find(
      (n) => out.has(n.toLowerCase()),
   );
}

/**
 * A rollup skipped for the query's gate (`ROW_LEVEL_GATE`). Its detail never names
 * the gate's field or text: a caller may not learn a gate's shape from why
 * its query was answered live.
 */
/**
 * The gates written on a variant's run target ({@link entryGates}), for the
 * proof that they are exactly the live entry point's; a walk that cannot be
 * read is a gate the rollup cannot prove (`ROW_LEVEL_GATE`).
 */
export function writtenGatesOf(struct: unknown, model: unknown): EnforcedGates {
   const entries = entryGates(struct, model);
   if (entries === "unreadable") throw contractSkip();
   return enforcedGatesOf(entries);
}

export function contractSkip(): LegDecline {
   return new LegDecline(
      "rollup_row_level_gate",
      "the query's source has an access rule this rollup cannot apply",
      { shapeCheck: true },
   );
}

/**
 * Why a join branch declines past an entry-point gate (the ungated-rows
 * rule for rollups), or undefined when it may answer: its joined base is
 * ungated (`baseGated`, its own, inherited and joined gates alike) and
 * re-applies no given-reading term, and every field the gate reads is one of
 * the query source's own plain columns. The gate is then grafted on the
 * variant's query source, which keeps the author's rows and columns, so it
 * filters the parents exactly as live does, before the re-pointed join reads
 * the rollup; the join-key checks keep each parent's rollup rows its own. A
 * gate that reads through any join (the re-pointed one above all: a filter on
 * a fanned-out rollup row admits a parent through one group while it
 * aggregates the others), a computed dimension, or a measure declines
 * (`ROW_LEVEL_GATE`).
 */
export function joinGateDecline(
   gates: EnforcedGates,
   struct: unknown,
   plan: RollupVariantPlan,
): LegDecline | undefined {
   if (plan.baseGated !== false || (plan.readTimeTerms ?? []).length > 0) {
      return contractSkip();
   }
   const fields = new Map(
      (
         ((struct as { fields?: unknown[] } | undefined)?.fields ?? []) as {
            name?: unknown;
            as?: unknown;
            e?: unknown;
            join?: unknown;
            expressionType?: unknown;
         }[]
      ).map((f) => [activeName(f), f] as const),
   );
   for (const expr of [...gates.authorize, ...gates.accessFilter]) {
      for (const id of malloyIdentifiers(expr)) {
         const f = fields.get(id);
         if (!f) continue;
         const plain =
            f.e === undefined &&
            f.join === undefined &&
            (f.expressionType === undefined || f.expressionType === "scalar");
         if (!plain) return contractSkip();
      }
   }
   return undefined;
}

/**
 * The gates the live entry point carries ({@link entryGates}), or undefined
 * when it has none. A walk that cannot be read counts as a gate no rollup
 * proves.
 */
export function liveEntryPointGates(
   struct: unknown,
   modelDef: unknown,
): EnforcedGates | undefined {
   const entries = entryGates(struct, modelDef);
   if (entries === "unreadable")
      return { authorize: ["false"], accessFilter: [] };
   const gates = enforcedGatesOf(entries);
   return gates.authorize.length + gates.accessFilter.length > 0
      ? gates
      : undefined;
}

/**
 * The pre-proof for a query let past an entry-point gate (for rollups):
 * throw `ROW_LEVEL_GATE` unless the variant's run target is the author's source (its
 * `sourceID`), the gates written on it are exactly the live entry point's
 * (by route and expression, `sameGateSet`: one rule with `govern()`'s
 * re-proof), and every field those gates read is one of the rollup's grain
 * dimensions, so filtering its groups equals filtering the base's rows.
 */
export function proveGates(
   plan: RollupVariantPlan,
   query: Pick<RollupQuery, "gates" | "sourceID" | "struct">,
   routed: Awaited<ReturnType<typeof readPreparedQuery>>,
   variantModelDef: ModelDef | undefined,
): void {
   const live = query.gates;
   if (!live) return;
   const model = routed.modelDef ?? variantModelDef;
   const struct = model
      ? resolveStructRefSource<{ sourceID?: unknown }>(routed.structRef, model)
      : undefined;
   if (!struct || struct.sourceID !== query.sourceID) throw contractSkip();
   const written = writtenGatesOf(struct, model);
   if (!sameGateSet(live, written)) throw contractSkip();
   const fields = new Map(
      (
         ((query.struct as { fields?: unknown[] }).fields ?? []) as {
            name?: unknown;
            as?: unknown;
         }[]
      ).map((f) => [activeName(f), f]),
   );
   const grain = new Set(plan.grainDimensions);
   for (const expr of [...written.authorize, ...written.accessFilter]) {
      for (const id of malloyIdentifiers(expr)) {
         if (fields.has(id) && !grain.has(id)) throw contractSkip();
      }
   }
}

/**
 * The pre-proof of the re-applied `where:` (for given-reading terms): throw
 * `ROW_LEVEL_GATE` unless the variant's run target writes exactly the given-reading
 * terms the live run target applies, by text ({@link givenWhereCodes}), the
 * rule `govern()` re-proves on the routed compile. A rollup's build left them
 * out, so a variant without them would answer with every caller's rows.
 */
export function proveGivenTerms(
   query: Pick<RollupQuery, "struct">,
   routed: Awaited<ReturnType<typeof readPreparedQuery>>,
   variantModelDef: ModelDef | undefined,
): void {
   const model = routed.modelDef ?? variantModelDef;
   const struct = model
      ? resolveStructRefSource(routed.structRef, model)
      : undefined;
   const live = givenWhereCodes(query.struct);
   const written = struct ? givenWhereCodes(struct) : undefined;
   if (!live || !written || live.join("\u0000") !== written.join("\u0000")) {
      throw contractSkip();
   }
}

/** One query, as every rollup it is offered to reads it. */
export interface RollupQuery {
   /** The run target's name in the author's model. */
   localName: string;
   /** The run target's `sourceID`. */
   sourceID: string;
   /**
    * The live entry point's gates (the governor's walk), when it has any:
    * the router let the rollup leg past them, so a rollup answers only
    * when the same gates are written on its variant and each field they read
    * is a grain column (`proveGates`).
    */
   gates?: EnforcedGates;
   /** The run target's compiled definition. */
   struct: object;
   shape: ReturnType<typeof queryShapeOf>;
   /** The views of the run target the query reads by name. */
   views: string[];
   /**
    * Whether the query, its views expanded, holds raw SQL (`sql_*`): its text
    * names columns the compiler does not record, which a rollup may lack.
    */
   rawSql: boolean;
   /**
    * Whether the run target sets its own `timezone:`, which the rollup's
    * stored times are not read in ({@link RollupStatics}).
    */
   timeZoned?: boolean;
   /**
    * Set when the run target extends or renames the source the rollups
    * aggregate: that base's definition, and what the run target
    * adds to it.
    */
   extension?: { baseDef: unknown; delta?: SourceDelta };
   /**
    * Set when the query sets its own `timezone:`: every field path it reads,
    * expanded (undefined when one could not be read), for `zoneDecline`.
    */
   zoned?: { usage: string[][] | undefined };
}
