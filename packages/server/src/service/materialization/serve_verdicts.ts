// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's serve verdicts, as the facade's plan and bindings stand now:
 * whether each planned source is served and why not, the same answer before
 * anything is built (a preview), the tables the path report treats as live,
 * and the entry-point index both read.
 *
 * Effects: logs a verdict that cannot be computed, and reports none; counts
 * and warns once about each bound source a served copy leaves unserved for no
 * named reason (`not_rerooted`).
 */

import { sourceIDNamed } from "../source_identity";
import { isRollupOrigin, originOf } from "./domain/table_plans";
import { isSourceDef, type SourceDef } from "@malloydata/malloy";
import { logger } from "../../logger";
import {
   recordNotRerooted,
   recordServeVerdictsDuration,
} from "../../materialization_metrics";
import { errorCodeOf } from "../../error_code";
import type { Model } from "../model";
import { collectEntryPointGates } from "../gate_classification";
import { structsReachedFrom } from "../governance/ir/source_graph";
import { keepsGatesWhenReadExact } from "./domain/admission";
import type { TableRead } from "./domain/gate_policy";
import { pin, type Snapshot } from "./domain/binding";
import type { FreshnessManifest } from "./domain/types";
import type { PlanLifecycle } from "./plan_lifecycle";

type BuildPlan = PlanLifecycle["buildPlan"];
import {
   deriveDatabaseServeBindings,
   persistStoredColumnsOf,
} from "./serve/bind";
import {
   type LiveTableVerdict,
   liveVerdictKey,
   type MaterializedTableCatalog,
   type PlannedTable,
} from "./serve/query_path";
import {
   computeServeVerdicts,
   type ContractVerdict,
   type PersistedResultOf,
   type NotServedIn,
   type ReadThroughBase,
   refusedMessage,
   type ServedCopyOutcome,
   type ServeVerdict,
} from "./serve/serve_verdict";
import type { ServedCopyProblem } from "./serve/served_copy_types";
import { byActionability } from "./domain/source_decline";
import { optsOutOfPersist } from "./serve/bindings";
import type { DerivedSourceDef } from "./text/author_model";
import { previewNativeSchema } from "./stored_column_types";
import { reachableSourceIDs, SourceMap } from "./text/source_map";
import { ownLevelNotes, type AnnotationsDef } from "../annotations";
import { routeOfNote } from "../annotation_reader";

/** Whether a compiled source's own statement carries `#(materialize)`. */
function declaresMaterialize(def: unknown): boolean {
   const annotations = (def as { annotations?: AnnotationsDef } | undefined)
      ?.annotations;
   return ownLevelNotes(annotations).some(
      (n) => routeOfNote(n.text) === "materialize",
   );
}

/**
 * What the environment answers about where a package's tables can be written
 *, read live. `undefined` from either means "not known", which never
 * warns.
 */
export interface DeploymentFacts {
   /** Whether a connection's configured type can create a table. */
   connectionCanHoldTable(connectionName: string): boolean | undefined;
   /**
    * The `data_inlining_row_limit` above zero that the DuckLake catalog a
    * destination or connection names was found recording at its last attach.
    */
   dataInliningLimit?(name: string): number | undefined;
}

/** What the verdicts read of the facade that holds them. */
interface ServeVerdictsHost {
   readonly plan: PlanLifecycle;
   packageName(): string;
   /** The environment that holds the package, for the logs; absent when none does. */
   environmentName?(): string | undefined;
   models(): Map<string, Model>;
   publishedSurface():
      | { modelPath: string; names: string[]; queries?: string[] }[]
      | undefined;
   snapshot(): Snapshot;
   databaseEntries(): FreshnessManifest | undefined;
   /** The bound tables the bind held to their contracts and left out, by address. */
   contractVerdicts(): ReadonlyMap<string, ContractVerdict>;
   deploymentFacts(): DeploymentFacts | undefined;
   declarationOf(sourceID: string): unknown;
   persistedViewBuildIDs(): Set<string>;
}

/** The live serve verdicts the path report reads, by table and by source. */
interface LiveVerdicts {
   byTable: ReadonlyMap<string, LiveTableVerdict>;
   bySource: ReadonlyMap<string, LiveTableVerdict>;
}

/** Each entry point a caller may query, and what it reads. */
interface EntryPointIndex {
   /**
    * Each entry point: the sourceIDs it reads, the ones a query on it can
    * read a rollup of (`rollupIds`), and whether a row-level gate sits on
    * it.
    */
   roots: { gated: boolean; ids: Set<string>; rollupIds: Set<string> }[];
   /** Every sourceID an entry point reads; undefined when the package curates nothing. */
   reached: Set<string> | undefined;
   /** Every sourceID a query on an entry point can read a rollup of; as `reached`. */
   rollupReached: Set<string> | undefined;
}

export class ServeVerdicts {
   /**
    * Whether a refused source is declared with `#(materialize)`, by sourceID,
    * read once per plan (the plan is replaced wholesale, and with it the
    * models it was planned from).
    */
   private declaredMaterializeMemo:
      | { plan: unknown; models: unknown; ids: Map<string, boolean> }
      | undefined;
   private tableCatalogCache:
      | {
           plan: unknown;
           bound: FreshnessManifest | undefined;
           liveVerdicts: LiveVerdicts | undefined;
           catalog: MaterializedTableCatalog;
        }
      | undefined;
   private liveVerdictCache:
      | { key: readonly unknown[]; verdicts: LiveVerdicts | undefined }
      | undefined;
   private entryPointMemo:
      | { models: Map<string, Model>; index: EntryPointIndex | undefined }
      | undefined;
   /**
    * The plan whose verdicts last failed to compute: a status poll asks again
    * and again, so each plan's failure is warned once and then logged at
    * debug.
    */
   private verdictFailureWarnedFor: object | undefined;
   /**
    * Each source signalled `not_rerooted`, with the compiles of the served
    * copies that left it (each model's, by {@link copyGeneration}): a status
    * poll or a query reads the verdicts again and again, and only a new
    * compile of a copy that leaves it decides it again.
    */
   private readonly notRerootedSignalled = new Map<string, string>();

   constructor(private readonly host: ServeVerdictsHost) {}

   /**
    * Each materialized source's serve verdict, read from the plan and the
    * binding as they stand now. Reporting only: one that cannot be computed is logged and none is
    * returned, so the dry run, package read or status poll never fails here.
    */
   verdicts(): ServeVerdict[] {
      const plan = this.host.plan.buildPlan;
      if (!plan) return [];
      const start = performance.now();
      try {
         const computed = this.compute();
         recordServeVerdictsDuration(performance.now() - start, "computed");
         return computed;
      } catch (error) {
         recordServeVerdictsDuration(performance.now() - start, "failed");
         const fields = {
            packageName: this.host.packageName(),
            code: errorCodeOf(error),
         };
         if (this.verdictFailureWarnedFor === plan) {
            logger.debug("Could not compute serve verdicts", fields);
         } else {
            this.verdictFailureWarnedFor = plan;
            logger.warn("Could not compute serve verdicts", fields);
         }
         return [];
      }
   }

   /**
    * The package's materialized tables as the path report reads them: every
    * planned source by `sourceID`, and the database tables bound now.
    * Memoized on the plan, the bound entries and the live verdicts.
    */
   tableCatalog(): MaterializedTableCatalog {
      const { plan } = this.host;
      const liveVerdicts = this.liveVerdictsByTable();
      const bound = this.host.databaseEntries();
      const cached = this.tableCatalogCache;
      if (
         cached &&
         cached.plan === plan.buildPlan &&
         cached.bound === bound &&
         cached.liveVerdicts === liveVerdicts
      ) {
         return cached.catalog;
      }
      const planned = new Map<string, PlannedTable>();
      for (const [sourceID, source] of Object.entries(
         plan.buildPlan?.sources ?? {},
      )) {
         if (!source.sourceEntityId) continue;
         const compilerKey = plan.compilerKeys[source.sourceEntityId];
         planned.set(sourceID, {
            sourceID,
            name: source.name,
            sourceEntityId: source.sourceEntityId,
            ...(compilerKey ? { compilerKey } : {}),
            origin: originOf(source.origin),
            ...(source.modelPath ? { modelPath: source.modelPath } : {}),
            ...(isRollupOrigin(source.origin)
               ? { columns: declaredColumnsOfPlan(source.columns) }
               : {}),
         });
      }
      const catalog: MaterializedTableCatalog = {
         planned,
         bound: bound ?? {},
         ...(plan.buildPlan
            ? {
                 refused: new Set(
                    Object.keys(plan.buildPlan.refusedSources ?? {}),
                 ),
              }
            : {}),
         ...(liveVerdicts
            ? {
                 liveVerdicts: liveVerdicts.byTable,
                 sourceVerdicts: liveVerdicts.bySource,
              }
            : {}),
      };
      this.tableCatalogCache = {
         plan: plan.buildPlan,
         bound,
         liveVerdicts,
         catalog,
      };
      return catalog;
   }

   /**
    * {@link verdicts} with each verdict's serve path, from a compile-only
    * served copy over bindings declared from the plan's output columns,
    * before anything is built. Costs one served-copy compile per model, so it
    * runs only where a caller asks.
    */
   async preview(): Promise<ServeVerdict[]> {
      const verdicts = this.verdicts();
      try {
         return await this.withServePaths(verdicts);
      } catch (error) {
         logger.warn("Could not preview the serve paths", {
            packageName: this.host.packageName(),
            code: errorCodeOf(error),
         });
         return verdicts;
      }
   }

   private compute(): ServeVerdict[] {
      const host = this.host;
      const plan = host.plan;
      const buildPlan = plan.buildPlan;
      const models = host.models();
      const index = this.entryPointIndex(models);
      const persistedViews = new Map<string, PersistedResultOf>();
      for (const model of models.values()) {
         for (const v of model.persistedViewBuilds() ?? []) {
            persistedViews.set(v.buildSourceID, v);
         }
      }
      const servedCopy = servedCopyState(models);
      const materializeIDs = new Set(Object.keys(plan.materializePlans));
      // Pinned now: freshness is read once, as a query reads it.
      const pinned = pin(host.snapshot(), new Date());
      const reads = (
         ids: ReadonlySet<string>,
         sourceID: string | undefined,
         sourceName: string,
      ) =>
         sourceID !== undefined
            ? ids.has(sourceID)
            : [...ids].some((id) => sourceIDNamed(id, sourceName));
      const verdicts = computeServeVerdicts({
         plan: buildPlan,
         reachable: (sourceID, sourceName, rollup) =>
            index?.reached === undefined ||
            reads(
               (rollup ? index.rollupReached : index.reached) ?? new Set(),
               sourceID,
               sourceName,
            ),
         gated: (sourceID, sourceName, _modelPath, rollup) => {
            const reaching = (index?.roots ?? []).filter((root) =>
               reads(rollup ? root.rollupIds : root.ids, sourceID, sourceName),
            );
            return reaching.length > 0 && reaching.every((root) => root.gated);
         },
         // The router's own question, asked of the source's own table: a
         // rollup's leg past a gate, with its variant proven at plan; the
         // served copy over a table it keeps the gate on.
         keepsGate: (sourceID) =>
            verdictKeepsGate(
               isRollupOrigin(buildPlan?.sources?.[sourceID]?.origin)
                  ? {
                       rollup: true,
                       keptAtPlan: plan.rollupsKeepingGates.has(sourceID),
                       table: { tier: "database" },
                    }
                  : { rollup: false, table: { tier: "database" } },
            ),
         refusedAtBind: (_sourceID, source) => this.refusedAtBind(source),
         boundEntityIds: new Set(Object.keys(host.databaseEntries() ?? {})),
         freshEntityIds: new Set(Object.keys(pinned.compilerManifest.entries)),
         contractVerdicts: host.contractVerdicts(),
         materialize: (sourceID) => {
            if (!materializeIDs.has(sourceID)) return undefined;
            return servedCopy.on ? "serves" : "off";
         },
         // Judged per source: a model whose copy has yet to compile for the
         // first time blanks the judgement only of the sources it holds.
         servedCopyOutcome: (sourceID) =>
            servedCopy.on && !servedCopy.uncompiledHolds(sourceID)
               ? servedCopyOutcomeOf(
                    sourceID,
                    buildPlan?.sources?.[sourceID]?.modelPath,
                    servedCopy.compiled,
                    (id) => buildPlan?.sources?.[id]?.sourceEntityId,
                 )
               : undefined,
         readThroughBase: (sourceID) =>
            servedCopy.on && !servedCopy.uncompiled
               ? readThroughBaseIn(
                    sourceID,
                    servedCopy.compiled,
                    (id) => buildPlan?.sources?.[id]?.sourceEntityId,
                 )
               : undefined,
         persistedViewOf: (sourceID) => persistedViews.get(sourceID),
         declaredMaterialize: (sourceID) =>
            this.declaredMaterialize(buildPlan, sourceID),
         connectionCanHoldTable: (name) =>
            host.deploymentFacts()?.connectionCanHoldTable(name),
      });
      this.signalNotRerooted(verdicts, servedCopy.compiled);
      return verdicts;
   }

   /**
    * A bound source a model's served copy holds and leaves as written with no
    * `served-copy-not-served` reason (`not_rerooted`) is a Publisher defect,
    * not an author's mistake: counted, and warned with the models that leave
    * it, once per source per compile of the copies that leave it.
    */
   private signalNotRerooted(
      verdicts: readonly ServeVerdict[],
      compiled: readonly CompiledServedCopy[],
   ): void {
      for (const v of verdicts) {
         const models = (v.notServedIn ?? [])
            .filter((n) => n.reasons.includes("not_rerooted"))
            .map((n) => n.model);
         if (models.length === 0) continue;
         const generation = models
            .map((model) => {
               const copy = compiled.find((c) => c.modelPath === model);
               return `${model}#${copy ? copyGeneration(copy.problems) : "-"}`;
            })
            .join("|");
         if (this.notRerootedSignalled.get(v.sourceID) === generation) continue;
         this.notRerootedSignalled.set(v.sourceID, generation);
         recordNotRerooted(v.tier);
         logger.warn(
            "A bound materialized source is not re-rooted on its table, for no named reason, so its queries in those models are answered live. This is a Publisher defect",
            {
               environmentName: this.host.environmentName?.(),
               packageName: this.host.packageName(),
               sourceName: v.sourceName,
               models,
               tier: v.tier,
               reason: "not_rerooted",
            },
         );
      }
   }

   /** {@link declaredMaterializeMemo}'s read. */
   private declaredMaterialize(plan: unknown, sourceID: string): boolean {
      const models = this.host.models();
      let memo = this.declaredMaterializeMemo;
      if (!memo || memo.plan !== plan || memo.models !== models) {
         memo = { plan, models, ids: new Map() };
         this.declaredMaterializeMemo = memo;
      }
      let declared = memo.ids.get(sourceID);
      if (declared === undefined) {
         declared = declaresMaterialize(this.host.declarationOf(sourceID));
         memo.ids.set(sourceID, declared);
      }
      return declared;
   }

   /**
    * The tables no query can be answered from, for the path report: keyed by
    * `sourceEntityId` ({@link liveVerdictKey}), a table only when
    * every planned source sharing it on that tier is `live`. Staleness is left
    * out (the report decides it per query), and every other reason reads no
    * clock, so this is memoized on the facts the verdicts read.
    */
   private liveVerdictsByTable(): LiveVerdicts | undefined {
      const host = this.host;
      const plan = host.plan;
      const models = host.models();
      const key = [
         plan.buildPlan,
         host.databaseEntries(),
         host.contractVerdicts(),
         plan.databaseSourceEligibility,
         models,
         // Read live, not replaced wholesale, so they key the memo by what
         // they answer for this plan.
         this.deploymentSignature(),
         // Each model's served copy compiles after the bind and is dropped on
         // invalidation; a `#(materialize)` verdict reads it.
         servedCopyState(models).signature,
      ];
      const cached = this.liveVerdictCache;
      if (cached && cached.key.every((part, i) => part === key[i])) {
         return cached.verdicts;
      }
      let verdicts: LiveVerdicts | undefined;
      if (plan.buildPlan) {
         const sources = plan.buildPlan.sources ?? {};
         const perTable = new Map<string, ServeVerdict[]>();
         const bySource = new Map<string, LiveTableVerdict>();
         // A `#@ persist` source the served copy leaves is reported per
         // query by the leg's own decline code, which says more than
         // `served_copy`; only a `#(materialize)` one is re-read here.
         const liveFor = (v: ServeVerdict) =>
            v.verdict === "live" &&
            !!v.reason &&
            v.reason !== "stale" &&
            (v.reason !== "served_copy" || v.origin === "materialize");
         for (const verdict of this.verdicts()) {
            if (liveFor(verdict) && !bySource.has(verdict.sourceID)) {
               bySource.set(verdict.sourceID, {
                  reason: verdict.reason as string,
                  sourceName: verdict.sourceName,
               });
            }
            const entityId = sources[verdict.sourceID]?.sourceEntityId;
            if (!entityId) continue;
            const tableKey = liveVerdictKey(entityId);
            const list = perTable.get(tableKey) ?? [];
            list.push(verdict);
            perTable.set(tableKey, list);
         }
         const byTable = new Map<string, LiveTableVerdict>();
         for (const [tableKey, tableVerdicts] of perTable) {
            if (!tableVerdicts.every(liveFor)) continue;
            const first = tableVerdicts[0];
            byTable.set(tableKey, {
               reason: first.reason as string,
               sourceName:
                  sources[first.sourceID]?.preaggregate?.baseSourceName ??
                  first.sourceName,
            });
         }
         verdicts = { byTable, bySource };
      }
      this.liveVerdictCache = { key, verdicts };
      return verdicts;
   }

   /** What the deployment facts answer for this plan's sources, as a memo key. */
   private deploymentSignature(): string {
      const facts = this.host.deploymentFacts();
      if (!facts) return "";
      const parts: string[] = [];
      for (const source of Object.values(
         this.host.plan.buildPlan?.sources ?? {},
      )) {
         parts.push(
            `c:${source.connectionName}=${facts.connectionCanHoldTable(source.connectionName)}`,
         );
      }
      return parts.join("|");
   }

   /**
    * Why the bind refuses a planned source, as the bind decides it, or
    * undefined when it keeps it. Rollups need not appear in the database
    * record, so only an authored source missing from it, or one it names as
    * refused, counts.
    */
   private refusedAtBind(source: {
      name: string;
      sourceEntityId: string;
      origin?: string;
   }): string | undefined {
      const { plan } = this.host;
      const never = "the source was never examined for eligibility";
      const eligibility = plan.databaseSourceEligibility;
      if (!eligibility) return undefined;
      const refused = eligibility.refused[source.sourceEntityId];
      if (refused !== undefined) return refused;
      if (
         !isRollupOrigin(source.origin) &&
         !eligibility.eligibleEntityIds.has(source.sourceEntityId)
      ) {
         return never;
      }
      return undefined;
   }

   /**
    * Each verdict's serve path, for every kind of declaration: the served copy
    * compiled over bindings declared from the plan's output columns names the
    * sources it re-roots; a rollup is the rollup leg's. Nothing is built or
    * read.
    */
   private async withServePaths(
      verdicts: ServeVerdict[],
   ): Promise<ServeVerdict[]> {
      const host = this.host;
      const plan = host.plan;
      const sources = plan.servingPlan()?.sources ?? {};
      const eligible = plan.databaseSourceEligibility?.eligibleEntityIds;
      const viewBuilds = host.persistedViewBuildIDs();
      const entries: FreshnessManifest = {};
      for (const source of Object.values(sources)) {
         entries[source.sourceEntityId] = {
            tableName: `preview_${source.sourceEntityId}`,
            connectionName: source.connectionName,
         };
      }
      const persistSchema = (sourceID: string) =>
         persistStoredColumnsOf(host.declarationOf(sourceID));
      const bindings = deriveDatabaseServeBindings({
         entries,
         planSources: sources,
         materializePlans: plan.materializePlans,
         eligible: (sourceID) =>
            !!eligible?.has(sources[sourceID]?.sourceEntityId ?? ""),
         persistSchema,
         notPersist: (sourceID) => viewBuilds.has(sourceID),
      }).map((b) => previewNativeSchema(b, sources));
      const rerooted = new Set<string>();
      const throughBase = new Set<string>();
      const gateDeclined = new Set<string>();
      const problems = new Map<string, string>();
      // Each model's preview copy, for what a refused refinement reads
      // through: judged from the preview's own bindings, never the bind's.
      const copies: CompiledServedCopy[] = [];
      for (const [modelPath, model] of host.models()) {
         const preview = await model.previewServedCopy?.(bindings);
         if (preview) {
            copies.push({
               modelPath,
               modelDef: model.getModelDef?.(),
               rerooted: preview.rerooted,
               throughBase: preview.throughBase,
               gateDeclined: preview.gateDeclined,
               gateDeclinesSource: preview.gateDeclinesSource,
               chainDeclined: preview.chainDeclined,
               servedChainOf: preview.servedChainOf,
               problems: preview.problems,
            });
         }
         for (const id of preview?.rerooted ?? []) rerooted.add(id);
         for (const id of preview?.throughBase ?? []) throughBase.add(id);
         for (const id of preview?.gateDeclined ?? []) gateDeclined.add(id);
         for (const p of preview?.problems ?? []) {
            if (p.sourceID && !problems.has(p.sourceID)) {
               problems.set(p.sourceID, p.reason);
            }
         }
      }
      const buildPlan = plan.buildPlan;
      return verdicts.map((verdict) => {
         const v = refusedReadThrough(verdict, buildPlan, (sourceID) =>
            readThroughBaseIn(
               sourceID,
               copies,
               (id) => buildPlan?.sources?.[id]?.sourceEntityId,
            ),
         );
         const path = v.readsThrough
            ? { path: "served_copy" as const, reason: "through_base" }
            : servePathOf(v, {
                 rerooted,
                 throughBase,
                 gateDeclined,
                 problems,
              });
         return {
            ...v,
            servePath: path.path,
            ...(path.reason !== undefined
               ? { servePathReason: path.reason }
               : {}),
         };
      });
   }

   /**
    * The package's entry points and what each reads, or undefined when that
    * cannot be told. Memoized on the models map, which a load or reload
    * replaces wholesale along with the surface it curates.
    */
   private entryPointIndex(
      models: Map<string, Model>,
   ): EntryPointIndex | undefined {
      if (this.entryPointMemo?.models === models) {
         return this.entryPointMemo.index;
      }
      let index: EntryPointIndex | undefined;
      try {
         index = this.buildEntryPointIndex(models);
      } catch (error) {
         logger.debug("Could not read which sources the entry points reach", {
            packageName: this.host.packageName(),
            code: errorCodeOf(error),
         });
         index = undefined;
      }
      this.entryPointMemo = { models, index };
      return index;
   }

   /**
    * Each entry point a caller may query (a published source or named query,
    * or every model's when the package curates nothing), the sourceIDs it
    * reads, and whether it carries a row-level gate, the question routing
    * asks of a query's entry point. Undefined when a model has no compiled
    * definition: a false `unreachable` or `row_level_gate` is a false alarm,
    * so unknown stays quiet.
    */
   private buildEntryPointIndex(
      models: Map<string, Model>,
   ): EntryPointIndex | undefined {
      const surface = this.host.publishedSurface();
      const entries =
         surface ??
         [...models].map(([modelPath, model]) => ({
            modelPath,
            names: (model.getSources() ?? []).flatMap((source) =>
               source.name ? [source.name] : [],
            ),
            queries: (model.getQueries?.() ?? []).flatMap((query) =>
               query.name ? [query.name] : [],
            ),
         }));
      const roots: EntryPointIndex["roots"] = [];
      for (const { modelPath, names, queries } of entries) {
         const model = models.get(modelPath);
         const modelDef = model?.getModelDef();
         // An empty or markdown-only notebook has no definition and names
         // nothing, so it reaches nothing: it must not unknow the rest. A
         // model that failed to compile is unknown, not empty, and stays so.
         if (
            model &&
            !modelDef &&
            !names.length &&
            !queries?.length &&
            model.getCompilationError() === undefined
         ) {
            continue;
         }
         if (!model || !modelDef) return undefined;
         // Gated as the router's veto finds it: the governor's walk of the
         // entry point's own and inherited gates (`collectEntryPointGates`).
         const gated = (struct: SourceDef): boolean =>
            collectEntryPointGates(struct, modelDef, new Set(), true).length >
            0;
         // A stored base this model reaches only through a file it does not
         // import (a source it names is declared over it there) is reached.
         const declared = model.declaredAncestors();
         const withDeclared = (ids: Set<string>): Set<string> => {
            for (const [ancestor, descendants] of declared) {
               if (descendants.some((d) => ids.has(d))) ids.add(ancestor);
            }
            return ids;
         };
         // What the rollup leg tries for a query on a source: the rollups
         // of each source it refines, across files, and of each source it
         // joins, by the router's own chain (`RefinementChains`). A source
         // reached only as a query's input is not one: its rows are not the
         // query's.
         const map = SourceMap.of(modelDef);
         const rollupIdsOf = (sourceID: unknown): Set<string> =>
            typeof sourceID === "string"
               ? new Set([
                    ...(model.refinementChain?.(sourceID) ?? [sourceID]),
                    ...map.joinsOf(sourceID).flatMap((j) => j.sourceID ?? []),
                 ])
               : new Set();
         for (const name of names) {
            const entry = modelDef.contents?.[name];
            if (!entry || !isSourceDef(entry)) continue;
            roots.push({
               gated: gated(entry),
               ids: withDeclared(
                  reachableSourceIDs(
                     structsReachedFrom([entry], modelDef),
                     modelDef,
                  ),
               ),
               rollupIds: rollupIdsOf(entry.sourceID),
            });
         }
         // A published named query reads its source, and whatever its
         // pipeline names; it is gated as its run target is.
         for (const name of queries ?? []) {
            const query = modelDef.contents?.[name] as
               | { type?: string; structRef?: unknown }
               | undefined;
            if (query?.type !== "query") continue;
            const ref = query.structRef;
            const base =
               typeof ref === "string"
                  ? modelDef.contents?.[ref]
                  : (ref as SourceDef | undefined);
            const ids = reachableSourceIDs([query], modelDef);
            const source = base && isSourceDef(base) ? base : undefined;
            if (source) {
               for (const id of reachableSourceIDs(
                  structsReachedFrom([source], modelDef),
                  modelDef,
               )) {
                  ids.add(id);
               }
            }
            roots.push({
               gated: !!source && gated(source),
               ids: withDeclared(ids),
               rollupIds: rollupIdsOf(source?.sourceID),
            });
         }
      }
      const reached =
         surface === undefined
            ? undefined
            : new Set(roots.flatMap((root) => [...root.ids]));
      const rollupReached =
         surface === undefined
            ? undefined
            : new Set(roots.flatMap((root) => [...root.rollupIds]));
      return { roots, reached, rollupReached };
   }
}

/**
 * What the models' served copies re-root, by author `sourceID`,
 * as each one's last committed compile left them: `on` when any model's
 * served copy is enabled, `uncompiled` when one has yet to compile for the
 * first time, and a `signature` that changes whenever either does.
 * `uncompiledHolds` says whether such a model holds a source, so its
 * judgement waits for that model's first compile.
 */
function servedCopyState(models: ReadonlyMap<string, Model>): {
   on: boolean;
   uncompiled: boolean;
   ids: ReadonlySet<string>;
   /** Each model whose served copy has compiled, and what it left. */
   compiled: readonly CompiledServedCopy[];
   uncompiledHolds: (sourceID: string) => boolean;
   signature: string;
} {
   let on = false;
   let uncompiled = false;
   const ids = new Set<string>();
   const compiled: CompiledServedCopy[] = [];
   const parts: string[] = [];
   const uncompiledModels: Model[] = [];
   for (const [modelPath, model] of models) {
      const reread = model.servedCopySourceIDs?.();
      if (reread === undefined) continue;
      on = true;
      if (reread === "uncompiled") {
         uncompiled = true;
         uncompiledModels.push(model);
         continue;
      }
      for (const id of reread) ids.add(id);
      const problems = model.servedCopyProblems?.() ?? [];
      const throughBase = model.servedCopyThroughBaseIDs?.() ?? new Set();
      const gateDeclined = model.servedCopyGateDeclinedIDs?.() ?? new Set();
      compiled.push({
         modelPath,
         modelDef: model.getModelDef?.(),
         rerooted: reread,
         throughBase,
         gateDeclined,
         gateDeclinesSource: (name) =>
            model.servedCopyGateDeclinesSource?.(name) ?? false,
         chainDeclined: model.servedCopyChainDeclinedIDs?.() ?? new Set(),
         servedChainOf: (sourceID) => model.servedCopyServedChainOf?.(sourceID),
         problems,
      });
      parts.push(
         `${modelPath}=${problems.map((p) => `${p.reason}/${p.sourceID ?? ""}`).join(";")}` +
            `/${[...throughBase].sort().join(";")}` +
            `/${[...gateDeclined].sort().join(";")}`,
      );
   }
   const signature = on
      ? `${uncompiled ? "uncompiled" : "compiled"}:${[...ids].sort().join(",")}:${parts.join("|")}`
      : "off";
   // Holds as `servedCopyOutcomeOf` reads it: the model declares or
   // imports the source.
   const uncompiledHolds = (sourceID: string) =>
      uncompiledModels.some(
         (model) => sourceMapOf(model).node(sourceID) !== undefined,
      );
   return {
      on,
      uncompiled,
      ids,
      compiled,
      uncompiledHolds,
      signature,
   };
}

/**
 * A model's source map, read once per model: its IR never changes, and
 * `/status` reads the verdicts on every poll.
 */
const sourceMaps = new WeakMap<Model, SourceMap>();
function sourceMapOf(model: Model): SourceMap {
   let map = sourceMaps.get(model);
   if (!map) {
      map = SourceMap.of(model.getModelDef?.());
      sourceMaps.set(model, map);
   }
   return map;
}

/**
 * Which compile of a model's served copy left `problems`, as a number: each
 * compile records its own problems array, so its identity names the compile.
 */
const copyGenerations = new WeakMap<object, number>();
let lastCopyGeneration = 0;
function copyGeneration(problems: readonly ServedCopyProblem[]): number {
   let generation = copyGenerations.get(problems);
   if (generation === undefined) {
      generation = ++lastCopyGeneration;
      copyGenerations.set(problems, generation);
   }
   return generation;
}

/** One model's compiled served copy, as the verdicts read it. */
interface CompiledServedCopy {
   modelPath: string;
   modelDef: unknown;
   /** The sources it re-rooted on a stored table. */
   rerooted: ReadonlySet<string>;
   /** The sources it left as written, read through a base it re-rooted. */
   throughBase: ReadonlySet<string>;
   /**
    * The sources it re-roots, or serves through a re-rooted base, whose
    * row-level gate it cannot graft: their queries are answered live.
    */
   gateDeclined?: ReadonlySet<string>;
   /**
    * Whether it would decline a query on the source of this name for a
    * row-level gate it cannot graft, for a source it holds no binding for.
    * Absent: never.
    */
   gateDeclinesSource?(name: string): boolean;
   /**
    * The sources whose presence on a query's chain makes it decline the
    * query (opted out of persist, or exposing an uncarried field), as
    * `checkOptOut` reads them. Absent: none.
    */
   chainDeclined?: ReadonlySet<string>;
   /**
    * The chain the copy walks for a query on a source when it declines one
    * for a source on it ({@link chainDeclined}): the copy's own, where a
    * re-rooted source reads its table and no longer reaches what it was
    * built from. Undefined (or absent) when the copy does not hold it: the
    * author's chain is read instead.
    */
   servedChainOf?(sourceID: string): readonly string[] | undefined;
   /** What its `served-copy-not-served` warnings are read from. */
   problems: readonly ServedCopyProblem[];
}

/**
 * How the compiled served copies left one source they read, the same for a
 * `#(materialize)` source and a `#@ persist` one. A model reads its table
 * when its copy re-roots it, or reads it through a re-rooted base whose
 * table it shares (an extension inheriting `#@ persist`, one content
 * address); an extension with a table of its own read through its base does
 * not read that table. Every model that holds it (its compiled model
 * declares or imports it, or a warning names it) and does not read it is
 * listed, with every `served-copy-not-served` reason it gives for the source
 * (its own, and its whole copy's), most actionable first, then
 * `inherited_gate` whenever the copy re-roots it, or reads it through a
 * re-rooted base, but cannot graft its row-level gate (its queries are
 * answered live). A source the copy re-roots but declines every query on for
 * a source on its chain (`chainDeclined`) is not read either: it is listed
 * with that source's reason, `classification_not_kept`, or `opted_out` for
 * one that opts out of persist. With none of those, `through_base` (a refinement left as written
 * by design, read through a re-rooted base that does not share its table)
 * or `not_rerooted` (no reason at all: a Publisher defect). When no model
 * holds it and none reads it, the declaring model is listed, `not_rerooted`.
 */
export function servedCopyOutcomeOf(
   sourceID: string,
   declaredIn: string | undefined,
   compiled: readonly CompiledServedCopy[],
   entityOf: (sourceID: string) => string | undefined,
): ServedCopyOutcome {
   const entity = entityOf(sourceID);
   let serves = false;
   const notServedIn: NotServedIn[] = [];
   for (const copy of compiled) {
      const map = SourceMap.of(copy.modelDef);
      const node = map.node(sourceID);
      const sharesRerootedTable =
         copy.throughBase.has(sourceID) &&
         entity !== undefined &&
         [...copy.rerooted].some((id) => entityOf(id) === entity);
      // Declined at query time and answered live, under the author's gate:
      // its own gate, or the re-rooted base's it is read through, cannot be
      // grafted on the copy.
      const gateDeclined = gateDeclinedIn(copy, sourceID);
      // Declined at query time and answered live, as `checkOptOut` declines
      // it: a source on its chain opts out of persist, or its served copy
      // exposes a field the compile of record does not classify or carry.
      const chainReasons = chainDeclinedReasons(copy, map, sourceID);
      if (
         !gateDeclined &&
         chainReasons.length === 0 &&
         (copy.rerooted.has(sourceID) || sharesRerootedTable)
      ) {
         serves = true;
         continue;
      }
      const own = copy.problems.filter((p) => p.sourceID === sourceID);
      const holds = own.length > 0 || node !== undefined;
      if (!holds) continue;
      const whole = copy.problems.filter((p) => p.sourceID === undefined);
      const reasons = byActionability([
         ...[...own, ...whole].map((p) => p.reason),
         ...chainReasons,
      ]);
      notServedIn.push({
         model: copy.modelPath,
         // A gate the copy cannot graft declines every query here, whatever
         // else the copy reports, so it is always named (last). Left as
         // written by design, reading a re-rooted base by name
         // (`through_base`): its own table is unread, and that is no defect.
         reasons: gateDeclined
            ? [...reasons, "inherited_gate"]
            : reasons.length > 0
              ? reasons
              : copy.throughBase.has(sourceID)
                ? ["through_base"]
                : ["not_rerooted"],
      });
   }
   if (!serves && notServedIn.length === 0 && declaredIn !== undefined) {
      notServedIn.push({ model: declaredIn, reasons: ["not_rerooted"] });
   }
   notServedIn.sort((a, b) => a.model.localeCompare(b.model));
   return { serves, notServedIn };
}

/**
 * The chain `copy` walks for a query on `sourceID` when it declines one for
 * a source on it (`checkOptOut`): the copy's own chain when it records one
 * ({@link CompiledServedCopy.servedChainOf}), where a re-rooted source no
 * longer reaches what it was built from, else the author's. Empty when
 * neither holds the source.
 */
function declineChainOf(
   copy: CompiledServedCopy,
   map: SourceMap,
   sourceID: string,
): readonly string[] {
   const served = copy.servedChainOf?.(sourceID);
   if (served) return served;
   const node = map.node(sourceID);
   return node ? map.chainOf(node.def) : [];
}

/**
 * Why `copy` declines every query on `sourceID` for a source on its chain
 * (`chainDeclined`, as `checkOptOut` reads it, along {@link declineChainOf}):
 * each chained source's own served-copy reasons (`classification_not_kept`),
 * and `opted_out` for one that opts out of persist. Empty when none is
 * declined.
 */
function chainDeclinedReasons(
   copy: CompiledServedCopy,
   map: SourceMap,
   sourceID: string,
): string[] {
   if (!copy.chainDeclined?.size) return [];
   const declined = declineChainOf(copy, map, sourceID).filter((id) =>
      copy.chainDeclined?.has(id),
   );
   return declined.flatMap((id) => {
      const chained = map.node(id)?.def as DerivedSourceDef | undefined;
      return [
         ...copy.problems.filter((p) => p.sourceID === id).map((p) => p.reason),
         ...(chained && optsOutOfPersist(chained) ? ["opted_out"] : []),
      ];
   });
}

/**
 * The stored source `sourceID` refines (by `extend` or rename, never across
 * a query) that a compiled copy re-roots and does not decline for a gate: a
 * source with no table of its own, left as written, reads that table by
 * name. Its name, and its table's `tableId` as the plan addresses it.
 * Undefined when no copy does.
 */
export function readThroughBaseIn(
   sourceID: string,
   compiled: readonly CompiledServedCopy[],
   entityIdOf: (sourceID: string) => string | undefined,
): ReadThroughBase | undefined {
   for (const copy of compiled) {
      const map = SourceMap.of(copy.modelDef);
      let node = map.node(sourceID);
      // A query on it that the copy declines for its own gate is answered
      // live, whatever base it reads: judged as a query on it is, by name
      // (it holds no binding, so it is never in `throughBase`).
      if (
         !node ||
         gateDeclinedIn(copy, sourceID) ||
         (node.name !== undefined &&
            copy.gateDeclinesSource?.(node.name) === true)
      ) {
         continue;
      }
      // Nor is one whose chain holds a source the copy declines every query
      // through (opted out of persist, or exposing an uncarried field), as
      // `checkOptOut` declines it.
      if (
         declineChainOf(copy, map, sourceID).some((id) =>
            copy.chainDeclined?.has(id),
         )
      ) {
         continue;
      }
      for (let hops = 0; node && hops < 64; hops++) {
         const base = node.base;
         if (!base || base.hop === "query" || base.sourceID === undefined) {
            break;
         }
         if (
            copy.rerooted.has(base.sourceID) &&
            !gateDeclinedIn(copy, base.sourceID)
         ) {
            const tableId = entityIdOf(base.sourceID);
            return {
               sourceName: map.node(base.sourceID)?.name ?? base.sourceID,
               sourceID: base.sourceID,
               ...(tableId !== undefined ? { tableId } : {}),
            };
         }
         node = map.node(base.sourceID);
      }
   }
   return undefined;
}

/**
 * Whether `copy` declines `sourceID` for a row-level gate it cannot graft,
 * as a query on it is declined: by the copy's own set, which names each
 * re-rooted source and each one read through a re-rooted base by its own
 * name's check (`gateDeclinedSourceIDs`), as the dry run's serve path reads
 * it.
 */
function gateDeclinedIn(copy: CompiledServedCopy, sourceID: string): boolean {
   return copy.gateDeclined?.has(sourceID) ?? false;
}

/**
 * A plan-refused source's verdict, its `readsThrough` and message judged
 * again by `readThrough` (the dry run's preview copies, in place of the
 * bind's). Any other verdict is returned as it is.
 */
function refusedReadThrough(
   v: ServeVerdict,
   buildPlan: BuildPlan | null | undefined,
   readThrough: (sourceID: string) => ReadThroughBase | undefined,
): ServeVerdict {
   const refused = buildPlan?.refusedSources?.[v.sourceID];
   if (
      !refused ||
      v.sourceID in (buildPlan?.sources ?? {}) ||
      v.verdict !== "live" ||
      v.reason !== "refused"
   ) {
      return v;
   }
   const base = readThrough(v.sourceID);
   const { readsThrough: _bind, ...rest } = v;
   return {
      ...rest,
      message: refusedMessage(refused.message, base?.sourceName),
      ...(base ? { readsThrough: base } : {}),
   };
}

/** A plan source's wire columns with both a name and a type. */
function declaredColumnsOfPlan(
   columns: readonly { name?: string; type?: string }[] | undefined,
): { name: string; type: string }[] {
   return (columns ?? []).flatMap((c) =>
      c.name && c.type ? [{ name: c.name, type: c.type }] : [],
   );
}

/**
 * On a dry run, the path that will answer queries on a source (`servePath`)
 * and, when that is not its own table, why (`servePathReason`).
 */
function servePathOf(
   v: ServeVerdict,
   preview: {
      rerooted: ReadonlySet<string>;
      throughBase: ReadonlySet<string>;
      gateDeclined: ReadonlySet<string>;
      problems: ReadonlyMap<string, string>;
   },
): {
   path: "served_copy" | "rollup" | "live" | "extract";
   reason?: string;
} {
   // Over an extract's reader, it is answered from the extract.
   if (v.verdict === "extract") return { path: "extract" };
   // A refused declaration has no table to serve from, a rollup's included.
   if (v.verdict === "live" && v.reason === "refused") {
      return { path: "live", reason: "refused" };
   }
   if (v.origin === "rollup") return { path: "rollup" };
   // A row-level gate declared on a base the re-root replaces cannot be
   // grafted on the served copy: its queries are answered live.
   if (preview.gateDeclined.has(v.sourceID)) {
      return { path: "live", reason: "inherited_gate" };
   }
   if (preview.rerooted.has(v.sourceID)) return { path: "served_copy" };
   // An extension of a re-rooted source, left as written: it reads that
   // source's table by name.
   if (
      preview.throughBase.has(v.sourceID) &&
      !preview.problems.has(v.sourceID)
   ) {
      return { path: "served_copy", reason: "through_base" };
   }
   return {
      path: "live",
      reason: preview.problems.get(v.sourceID) ?? v.reason ?? "not_rerooted",
   };
}

/**
 * Whether a source's own table keeps its entry point's gates, as the serve
 * verdict reports it: the router's own question, asked before any query. A
 * rollup is asked of its leg past a gate over its own table, with its variant
 * proven at plan (`keptAtPlan`); any other table of the served copy's leg
 * over that table, read exactly.
 */
export function verdictKeepsGate(
   source:
      | { rollup: true; keptAtPlan: boolean; table: TableRead }
      | { rollup: false; table: TableRead },
): boolean {
   if (source.rollup) {
      // The variant proven at plan, and the rollup's own table read past
      // the gate as the router judges it.
      return (
         source.keptAtPlan && keepsGatesWhenReadExact("rollup", [source.table])
      );
   }
   return keepsGatesWhenReadExact("served", [source.table]);
}
