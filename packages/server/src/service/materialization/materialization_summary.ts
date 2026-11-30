// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's materialization summary: one row per materialized source,
 * persisted view or query, and rollup, joining the build plan's refusals, the
 * last build's failures, the bound tables and the serve verdicts. The digest
 * `GET /status` carries is cut from the same rows.
 *
 * Pure: it reads what its caller hands it and computes no verdict itself.
 */

import type { components } from "../../api";
import type { PersistedViewName, RefusedRollup } from "./domain/package_plan";
import {
   isPersistedQuerySourceID,
   isRollupOrigin,
   originOf,
} from "./domain/table_plans";
import { readTier } from "./domain/placement";
import type { BuildPlan } from "./domain/types";
import type { ServeVerdict } from "./serve/serve_verdict";

export type MaterializationSummary =
   components["schemas"]["MaterializationSummary"];
export type MaterializationItem = components["schemas"]["MaterializationItem"];
export type MaterializationDigest =
   components["schemas"]["MaterializationDigest"];
type MaterializationMode = components["schemas"]["MaterializationMode"];

type PersistSourcePlan = NonNullable<BuildPlan["sources"]>[string];
type RefusedSource = NonNullable<BuildPlan["refusedSources"]>[string];

/** What the summary reads. */
export interface MaterializationSummaryInput {
   /** The plan's parts that name and refuse each item. */
   plan: {
      plan: BuildPlan | null;
      persistedViews: Readonly<Record<string, PersistedViewName>>;
      refusedRollups: Readonly<Record<string, RefusedRollup>>;
   };
   mode: MaterializationMode;
   /**
    * The serve verdicts, by sourceID. Absent: serving was not judged (a
    * compile plans a draft and binds nothing), so `serves` is `not_judged`.
    */
   verdicts?: readonly ServeVerdict[];
   /** The tables bound now. */
   bound: {
      /** Database tables by sourceEntityId, with what is known of each. */
      database: Readonly<
         Record<string, { tableName?: string; builtAt?: string }>
      >;
      /** Storage tables, by each sourceID a binding stores. */
      storage: ReadonlyMap<
         string,
         { destinationName: string; tablePath?: string; builtAt?: string }
      >;
   };
   /** The last build's failures this server knows, by sourceEntityId. */
   failures?: Readonly<Record<string, { reason: string }>>;
   /**
    * Under simulated materialization, what it states of each table it
    * predicted, by sourceEntityId: each item's `facts` carry them, and its
    * `table` and `builtAt` facts are `predicted`, since no table exists.
    */
   simulatedFacts?: ReadonlyMap<string, MaterializationItem["facts"]>;
}

/**
 * The `live` verdicts no build changes, judged on an item with no table: a
 * destination or connection that cannot hold it, the served copy switched
 * off, an upstream that cannot be read. A run skips such an item,
 * so it is `not_buildable`, never `awaiting_build`.
 */
const UNBUILDABLE_REASONS: ReadonlySet<string> = new Set([
   "destination_missing",
   "connection_cannot_hold_table",
   "materialization_off",
   "upstream_unread",
]);

const FAILED_FIX =
   "Fix what the failure names, then build again (POST …/materializations, or the CLI).";

/**
 * One summary row per item: the planned ones in the plan's order, then the
 * refused ones in the order the plan lists its refusals.
 */
export function materializationSummary(
   input: MaterializationSummaryInput,
): MaterializationSummary | undefined {
   const buildPlan = input.plan.plan;
   const sources = buildPlan?.sources ?? {};
   const refused = buildPlan?.refusedSources ?? {};
   const verdicts = new Map(
      (input.verdicts ?? []).map((v) => [v.sourceID, v] as const),
   );
   const items: MaterializationItem[] = [];
   for (const [sourceID, source] of Object.entries(sources)) {
      items.push(plannedItem(sourceID, source, verdicts.get(sourceID), input));
   }
   for (const [sourceID, refusal] of Object.entries(refused)) {
      // A rollup's refusal may sit beside its own plan entry, already listed.
      if (sourceID in sources) continue;
      items.push(refusedItem(sourceID, refusal, verdicts.get(sourceID), input));
   }
   if (items.length === 0) return undefined;
   return { mode: input.mode, counts: countsOf(items), items };
}

/**
 * The digest a `/status` poll carries: counts of every item, and the items
 * not answered from a table right now (any not `built`, or built and
 * answered live). `visible` says whether an item may be named to an
 * unauthenticated poll (it is on the package's published surface); one that
 * may not is counted in `hiddenNotServed` instead.
 */
export function materializationDigest(
   summary: MaterializationSummary,
   visible: (item: MaterializationItem) => boolean = () => true,
): MaterializationDigest {
   const notServed = summary.items.filter(
      (item) => item.state !== "built" || item.serves !== "serves",
   );
   const named = notServed.filter(visible);
   return {
      mode: summary.mode,
      counts: summary.counts,
      hiddenNotServed: notServed.length - named.length,
      notServed: named.map((item) => ({
         name: item.name,
         kind: item.kind,
         sourceID: item.sourceID,
         ...(item.modelPath !== undefined && { modelPath: item.modelPath }),
         tier: item.tier,
         state: item.state,
         serves: item.serves,
         ...(item.reason !== undefined && { reason: item.reason }),
      })),
   };
}

/**
 * The tier of an item no verdict judged (a draft's, a refused one's), by the
 * rule the verdict reads first: a storage binding storing it, else its
 * declared `storage=`.
 */
function unjudgedTier(storageBound: boolean, declaredStorage: boolean) {
   return readTier({
      storageBound,
      storageFresh: true,
      databaseBound: false,
      databaseFresh: false,
      declaredStorage,
   });
}

function countsOf(
   items: readonly MaterializationItem[],
): MaterializationSummary["counts"] {
   const counts = {
      built: 0,
      awaiting_build: 0,
      not_buildable: 0,
      refused: 0,
      failed: 0,
   };
   for (const item of items) counts[item.state] += 1;
   return counts;
}

/** How an item is named: its kind, declared name, and what it reads. */
function identityOf(
   sourceID: string,
   planName: string,
   origin: string | null | undefined,
   input: MaterializationSummaryInput,
   rollup: { baseSourceName: string; grainDimensions: string[] } | undefined,
): Pick<MaterializationItem, "name" | "kind" | "source" | "grain" | "queries"> {
   const view = input.plan.persistedViews[sourceID];
   if (view) {
      return {
         name: view.viewName,
         kind: "view",
         source: view.sourceName,
         queries: [`${view.sourceName} -> ${view.viewName}`],
      };
   }
   if (isPersistedQuerySourceID(sourceID) || origin === "query") {
      const name = planName.replace(/__query$/, "");
      return { name, kind: "query", queries: [name] };
   }
   if (isRollupOrigin(origin) || rollup) {
      return {
         name: planName,
         kind: "rollup",
         ...(rollup && {
            source: rollup.baseSourceName,
            grain: [...rollup.grainDimensions],
            queries: [rollup.baseSourceName],
         }),
      };
   }
   if (origin === "view") return { name: planName, kind: "view" };
   const kind = originOf(origin as "persist" | "materialize" | null);
   return {
      name: planName,
      kind: kind === "materialize" ? "materialize" : "persist",
      queries: [planName],
   };
}

function plannedItem(
   sourceID: string,
   source: PersistSourcePlan,
   verdict: ServeVerdict | undefined,
   input: MaterializationSummaryInput,
): MaterializationItem {
   const identity = identityOf(
      sourceID,
      source.name,
      source.origin,
      input,
      source.preaggregate ?? undefined,
   );
   const declaredStorage = source.annotationFields?.storage?.trim();
   const storageTable = input.bound.storage.get(sourceID);
   const tier =
      verdict?.tier ?? unjudgedTier(!!storageTable, !!declaredStorage);
   const databaseTable = input.bound.database[source.sourceEntityId];
   const boundTable =
      tier === "storage"
         ? storageTable && {
              table: storageTable.tablePath,
              builtAt: storageTable.builtAt,
           }
         : databaseTable && {
              table: databaseTable.tableName,
              builtAt: databaseTable.builtAt,
           };
   const failure = input.failures?.[source.sourceEntityId];
   const refusedAtBind =
      verdict?.verdict === "live" && verdict.reason === "refused";
   const bound =
      verdict?.verdict === "serves" ||
      (verdict?.verdict !== "awaiting_build" && !!boundTable);
   const state = stateOf({
      refusedAtBind,
      failed: !!failure,
      bound,
      verdict,
   });
   const destination =
      tier === "storage"
         ? (storageTable?.destinationName ?? declaredStorage)
         : source.connectionName;
   const facts: MaterializationItem["facts"] = [];
   // A simulated table was never created: what names it is a prediction.
   const basis = input.mode === "simulated" ? "predicted" : "exact";
   if (boundTable?.table) {
      facts.push({ fact: "table", value: boundTable.table, basis });
   }
   if (boundTable?.builtAt) {
      facts.push({ fact: "builtAt", value: boundTable.builtAt, basis });
   }
   facts.push(...(input.simulatedFacts?.get(source.sourceEntityId) ?? []));
   return {
      ...identity,
      sourceID,
      ...(source.sourceEntityId && { sourceEntityId: source.sourceEntityId }),
      ...(source.modelPath && { modelPath: source.modelPath }),
      tier,
      ...(destination && { destination }),
      mode: input.mode,
      state,
      serves: servesOf(refusedAtBind, verdict, !!failure),
      ...whyOf(state, verdict, failure),
      ...(facts.length > 0 && { facts }),
   };
}

/** A planned item's state, from what is bound, failed and judged. */
function stateOf(facts: {
   refusedAtBind: boolean;
   failed: boolean;
   bound: boolean;
   verdict: ServeVerdict | undefined;
}): MaterializationItem["state"] {
   if (facts.refusedAtBind) return "refused";
   if (facts.failed) return "failed";
   if (facts.bound) return "built";
   const { verdict } = facts;
   if (
      verdict?.verdict === "live" &&
      verdict.reason !== undefined &&
      UNBUILDABLE_REASONS.has(verdict.reason)
   ) {
      return "not_buildable";
   }
   return "awaiting_build";
}

/**
 * How queries on a planned item are answered right now: `serves` from its
 * table, `after_build` once a build binds one (nothing is bound yet), `live`,
 * or `not_judged` with no verdict. A failed item with nothing bound is `live`.
 */
function servesOf(
   refusedAtBind: boolean,
   verdict: ServeVerdict | undefined,
   failed: boolean,
): MaterializationItem["serves"] {
   if (refusedAtBind || !verdict) return "not_judged";
   if (verdict.verdict === "serves") return "serves";
   if (verdict.verdict === "awaiting_build")
      return failed ? "live" : "after_build";
   return "live";
}

/** The reason, message and fixes: a failure's, else the verdict's. */
function whyOf(
   state: MaterializationItem["state"],
   verdict: ServeVerdict | undefined,
   failure: { reason: string } | undefined,
): Pick<MaterializationItem, "reason" | "message" | "fixes"> {
   if (state === "failed" && failure) {
      return {
         reason: "build_failed",
         message: `The last build of it failed: ${failure.reason}`,
         fixes: [FAILED_FIX],
      };
   }
   if (!verdict) return {};
   return {
      ...(verdict.reason !== undefined && { reason: verdict.reason }),
      message: verdict.message,
      ...(verdict.fixes &&
         verdict.fixes.length > 0 && { fixes: verdict.fixes }),
   };
}

function refusedItem(
   sourceID: string,
   refusal: RefusedSource,
   verdict: ServeVerdict | undefined,
   input: MaterializationSummaryInput,
): MaterializationItem {
   const rollup = input.plan.refusedRollups[sourceID];
   const identity = identityOf(
      sourceID,
      refusal.name,
      isRollupOrigin(refusal.origin) || refusal.tier === "preaggregate"
         ? "rollup"
         : refusal.origin,
      input,
      rollup,
   );
   return {
      ...identity,
      sourceID,
      ...(refusal.modelPath && { modelPath: refusal.modelPath }),
      tier: unjudgedTier(false, refusal.tier === "storage"),
      mode: input.mode,
      state: "refused",
      serves: "not_judged",
      reason: refusal.reason,
      message: verdict?.message ?? refusal.message,
      ...(verdict?.fixes &&
         verdict.fixes.length > 0 && { fixes: verdict.fixes }),
      ...(verdict?.readsThrough && { readsThrough: verdict.readsThrough }),
   };
}
