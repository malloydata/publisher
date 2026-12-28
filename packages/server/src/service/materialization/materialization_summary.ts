// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's materialization summary: one row per materialized source,
 * persisted view or query, rollup, and `#(extract)`, joining the build plan's refusals, the
 * last build's failures, the bound tables and the serve verdicts. The digest
 * `GET /status` carries is cut from the same rows.
 *
 * Pure: it reads what its caller hands it and computes no verdict itself.
 */

import { queryNameOfBuildName } from "./domain/table_name";
import type { components } from "../../api";
import { findingWording } from "../../finding_wording";
import {
   extractFindingOf,
   type PlannedExtract,
} from "./domain/extract_generation";
import type { PersistedViewName, RefusedRollup } from "./domain/package_plan";
import {
   isPersistedQuerySourceID,
   isRollupOrigin,
   viewSubject,
} from "./domain/table_plans";
import type { BuildPlan } from "./domain/types";
import { type ServeVerdict, verdictReasonFacts } from "./serve/serve_verdict";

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
   };
   /**
    * By sourceID, the tables that the manifest does not name, where it names some that
    * the version does not know (`BoundVersion.outcome`).
    */
   notFound?: ReadonlySet<string>;
   /** The last build's failures this server knows, by sourceEntityId. */
   failures?: Readonly<Record<string, { reason: string }>>;
   /**
    * Under simulated materialization, what it states of each table it
    * predicted, by sourceEntityId: each item's `facts` carry them, and its
    * `table` and `builtAt` facts are `predicted`, since no table exists.
    */
   simulatedFacts?: ReadonlyMap<string, MaterializationItem["facts"]>;
   /**
    * The package's `#(extract)`s as planned, and which have a generation
    * bound now (by {@link extractBoundKey}). Absent: none are summarized (a
    * compile's draft plans none).
    */
   extracts?: {
      planned: readonly PlannedExtract[];
      bound: ReadonlySet<string>;
   };
}

/** The key an extract's bound generation is found by: its target and address. */
export function extractBoundKey(target: string, address: string): string {
   return `${target.toLowerCase()}\u0000${address}`;
}

const FAILED_FIX =
   "Fix what the failure names, then build again (POST …/materializations, or the CLI).";

/**
 * One summary row per item: the planned ones in the plan's order, then the
 * refused ones in the order the plan lists its refusals, then the extracts.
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
   for (const planned of input.extracts?.planned ?? []) {
      items.push(extractItem(planned, verdicts.get(planned.sourceID), input));
   }
   if (items.length === 0) return undefined;
   return { mode: input.mode, counts: countsOf(items), items };
}

/**
 * The digest a `/status` poll carries: counts of every item, and the items
 * not answered from a table right now (any not `bound`, or bound and
 * answered live). `visible` says whether an item may be named to an
 * unauthenticated poll (it is on the package's published surface); one that
 * may not is counted in `hiddenNotServed` instead.
 */
export function materializationDigest(
   summary: MaterializationSummary,
   visible: (item: MaterializationItem) => boolean = () => true,
): MaterializationDigest {
   const notServed = summary.items.filter(
      (item) => item.state !== "bound" || item.serves !== "serves",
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

function countsOf(
   items: readonly MaterializationItem[],
): MaterializationSummary["counts"] {
   const counts = {
      bound: 0,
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
         queries: [viewSubject(view)],
      };
   }
   if (isPersistedQuerySourceID(sourceID) || origin === "query") {
      const name = queryNameOfBuildName(planName);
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
   return {
      name: planName,
      kind: "materialize",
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
   const databaseTable = input.bound.database[source.sourceEntityId];
   const boundTable = databaseTable && {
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
   const destination = source.connectionName;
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
      tier: "database",
      ...(destination && { destination }),
      mode: input.mode,
      state,
      serves: servesOf(refusedAtBind, verdict, !!failure),
      ...whyOf(state, verdict, failure),
      ...(state === "awaiting_build" &&
         input.notFound?.has(sourceID) &&
         notFoundWhy(source.name)),
      ...(facts.length > 0 && { facts }),
      ...freshnessOf(verdict),
   };
}

/** A planned table's freshness status, as its verdict carries it. */
function freshnessOf(
   verdict: ServeVerdict | undefined,
): Pick<
   MaterializationItem,
   | "freshnessWindow"
   | "freshnessOrigin"
   | "freshnessState"
   | "nextDueAt"
   | "lastSkipReason"
> {
   if (!verdict) return {};
   const {
      freshnessWindow,
      freshnessOrigin,
      freshnessState,
      nextDueAt,
      lastSkipReason,
   } = verdict;
   return {
      ...(freshnessWindow !== undefined && { freshnessWindow }),
      ...(freshnessOrigin !== undefined && { freshnessOrigin }),
      ...(freshnessState !== undefined && { freshnessState }),
      ...(nextDueAt !== undefined && { nextDueAt }),
      ...(lastSkipReason !== undefined && { lastSkipReason }),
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
   if (facts.bound) return "bound";
   const { verdict } = facts;
   if (
      verdict?.verdict === "live" &&
      verdict.reason !== undefined &&
      verdictReasonFacts(verdict.reason)?.unbuildable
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

function notFoundWhy(sourceName: string): Pick<MaterializationItem, "message"> {
   const { message, why } = findingWording(
      "load-table-entry-missing",
      sourceName,
   );
   return { message: `${message} ${why}` };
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
      isRollupOrigin(refusal.origin) ? "rollup" : refusal.origin,
      input,
      rollup,
   );
   return {
      ...identity,
      sourceID,
      ...(refusal.modelPath && { modelPath: refusal.modelPath }),
      tier: "database",
      mode: input.mode,
      state: "refused",
      // A stored source over an extract's reader has no table of its own,
      // and is answered from the extract.
      serves: verdict?.verdict === "extract" ? "extract" : "not_judged",
      reason: refusal.reason,
      message: verdict?.message ?? refusal.message,
      ...(verdict?.fixes &&
         verdict.fixes.length > 0 && { fixes: verdict.fixes }),
      ...(verdict?.readsThrough && { readsThrough: verdict.readsThrough }),
   };
}

/**
 * An `#(extract)`'s row: `refused` with its load refusal, `failed` with
 * this server's last build failure, `bound` while a generation of it is
 * bound, else `awaiting_build`. Its queries read its copy and are never
 * answered live: until a generation is bound they fail 409
 * `EXTRACT_AWAITING_BUILD`, and a refused one's fail `EXTRACT_REFUSED`.
 */
function extractItem(
   planned: PlannedExtract,
   verdict: ServeVerdict | undefined,
   input: MaterializationSummaryInput,
): MaterializationItem {
   const name = planned.queryName;
   const queries =
      planned.targetKind === "view" && planned.sourceName && planned.viewName
         ? [`${planned.sourceName} -> ${planned.viewName}`]
         : [
              planned.targetKind === "source"
                 ? (planned.sourceName ?? name)
                 : name,
           ];
   const base = {
      name,
      kind: "extract" as const,
      ...(planned.targetKind === "view" && planned.sourceName
         ? { source: planned.sourceName }
         : {}),
      queries,
      sourceID: planned.sourceID,
      modelPath: planned.modelPath,
      tier: "extract" as const,
      destination: planned.destination?.name ?? planned.connection,
      mode: input.mode,
   };
   const finding = extractFindingOf(planned);
   if (finding) {
      return {
         ...base,
         state: "refused",
         serves: "not_judged",
         reason: "extract_finding",
         message: `${finding.code}: ${finding.message}`,
      };
   }
   const failure = input.failures?.[planned.sourceEntityId];
   const bound = !!input.extracts?.bound.has(
      extractBoundKey(planned.target, planned.address),
   );
   const state: MaterializationItem["state"] = failure
      ? "failed"
      : bound
        ? "bound"
        : "awaiting_build";
   return {
      ...base,
      sourceEntityId: planned.sourceEntityId,
      state,
      // Never `live`: until a generation is bound, its queries fail.
      serves: !verdict ? "not_judged" : bound ? "serves" : "after_build",
      ...whyOf(state, verdict, failure),
   };
}
