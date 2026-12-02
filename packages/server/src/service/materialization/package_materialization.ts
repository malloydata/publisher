// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package facade: one package version's materialization, composing
 * plan/, run/ and serve/ for `Package` and `Environment`, and the module's
 * one door for them. It holds whether a host owns the version, the run
 * outcomes and findings its summary and warnings report, and delegates the
 * rest to four collaborators:
 *
 * | Concern | Held by |
 * | --- | --- |
 * | The plan: load, stale, refresh, when current | {@link PlanLifecycle} (`plan_lifecycle.ts`) |
 * | Bind a manifest, swap the snapshot, push it to the models; the lapse, the retries, the holds | {@link BindingLifecycle} (`binding_lifecycle.ts`) |
 * | Serve verdicts, the preview, the path report's catalog | {@link ServeVerdicts} (`serve_verdicts.ts`) |
 * | Package warnings and publish rejections | `package_warnings.ts` |
 *
 * Its public surface is wide, not narrow, and it has grown: most members are
 * one accessor or one warning list each, in these groups: the package's
 * identity and files; the plan's lifecycle; the binding (bind, mark bound,
 * live, failed or host-owned, the manifest it holds); what it pushes to the
 * models (serving context, destinations, deployment facts); the serve
 * verdicts; and one method per package-warning family plus the load gate's
 * text, which `Package` composes in its own order. `facade_surface.spec.ts`
 * lists every public name, so a member added is a reviewed change and one
 * removed must be struck from the list; nothing stops the list growing.
 *
 * Effects: none of its own beyond its collaborators'.
 */

import type { SimulatedBuild } from "./simulated_build";
import { packageRelativeSourceID } from "./text/read_text";
import { type UpstreamStringCapability } from "./domain/string_reads";
import * as path from "path";
import { fileURLToPath } from "url";
import {
   type TargetContainer,
   targetContainerKey,
} from "./domain/target_containers";
import type { Connection, MalloyConfig, ModelDef } from "@malloydata/malloy";
import { components } from "../../api";
import type { ChainBuildRequest, ChainBuildText } from "./domain/chain_build";
import { callerVisibleText } from "../../package_relative_text";
import { type TableReadTrigger } from "../../materialization_metrics";
import type { LoadPackageOutcome } from "../../package_load/package_load_pool";
import {
   materializationDigest,
   materializationSummary,
   type MaterializationDigest,
   type MaterializationItem,
   type MaterializationSummary,
   type MaterializationSummaryInput,
} from "./materialization_summary";
import type { Model } from "../model";
import type { PackageModelPolicy } from "../model_policy";
import type { BuildPlanPackage } from "./plan/build_plan";
import {
   collisionGateLines,
   invalidFindingLines,
   loadGateText,
   nearMissGateLines,
   planCollisions,
} from "./plan/load_gate_text";
import { incrementalPolicyAdvisories } from "./plan/incremental_policy";
import type { PersistNameProblem } from "./domain/package_plan";
import { type Snapshot } from "./domain/binding";
import { type StoredTableSite } from "./run/stored_table_read";
import {
   type ServeVerdict,
   type ViewServeVerdict,
} from "./serve/serve_verdict";
import * as warnings from "./package_warnings";
import type { IncrementalCheckState } from "./package_warnings";
import type { IncrementalCheckFinding } from "./domain/incremental";
import { PlanLifecycle } from "./plan_lifecycle";
import type { StoredSubject } from "../extracts/extract_reader_stored";

import type {
   IndexedDimension,
   IndexUpstreamsEntry,
   IndexUpstreamsUnknown,
} from "./domain/index_upstreams";
import { indexReaches, renderIndexes } from "./plan/index_upstreams";
import { type DeploymentFacts, ServeVerdicts } from "./serve_verdicts";
import { SourceMap } from "./text/source_map";
import { gateJoinFreshnessWarnings } from "./plan/gate_join_freshness";
import type { KeptTable } from "./domain/types";
import { type UnprovenGeneration } from "./run/incremental_upstream";
import { isRollupOrigin, splitSourceID } from "./domain/table_plans";
import type {
   BuildManifest,
   BuildPlan,
   FreshnessManifest,
   ManifestEntry,
   ObservedColumns,
} from "./domain/types";

type ApiPackage = components["schemas"]["Package"];
type ApiPackageWarning = NonNullable<ApiPackage["warnings"]>[number];

/** A plan that plans nothing, as the build-plan route answers for none. */
const EMPTY_PLAN: BuildPlan = { graphs: [], sources: {} };

import type { BoundTables } from "./host";
import {
   BindingLifecycle,
   type BindUpdate,
   type CarriedHold,
   REREAD_REFUSALS,
   simulatedColumns,
   warehouseColumns,
} from "./binding_lifecycle";

export { toTableNameManifest } from "./binding_lifecycle";

/** What a {@link PackageMaterialization} reads of the package that holds it. */
export interface PackageMaterializationOwner {
   packageName(): string;
   /** The environment that holds the package, for the logs. */
   environmentName?(): string | undefined;
   versionId(): string | undefined;
   metadata(): ApiPackage;
   /** The models in service now; replaced wholesale on a reload. */
   models(): Map<string, Model>;
   /** The policy those models were built with; replaced with them. */
   modelPolicy(): PackageModelPolicy;
   packagePath(): string;
   malloyConfig(): MalloyConfig;
   /** One of the package's connections, by name, for the bind's column read. */
   connection(connectionName: string): Promise<Connection>;
   /** The package, for a main-thread build-plan compute. */
   buildPlanPackage: BuildPlanPackage;
   /**
    * The sources callers may query, by the model that publishes them, or
    * undefined when every source is queryable.
    */
   publishedSurface():
      | { modelPath: string; names: string[]; queries?: string[] }[]
      | undefined;
}

/** How long a `/status` digest is reused while what it reads stands. */
const DIGEST_TTL_MS = 5_000;

/** The facade as `Package.materialization()` hands it out: without the plan's state. */
export type PackageMaterializationView = Omit<PackageMaterialization, "plan">;

export class PackageMaterialization {
   /**
    * The plan, and everything compiled beside it. Read by the facade's
    * collaborators; `Package`'s test hooks set its eligibility through it,
    * and `Package.materialization()` leaves it out.
    */
   readonly plan: PlanLifecycle;
   /** The serve verdicts over the plan and the bindings here. */
   readonly verdicts: ServeVerdicts;
   /** The environment's storage destinations, for the served copy's compile. */
   private serveDestinationConfig?: () => MalloyConfig;
   /** The environment's deployment facts, read live. */
   private deploymentFacts?: DeploymentFacts;
   /** A destination's schema by name, resolved live. */
   private serveDestinationSchema?: (
      destinationName: string,
   ) => string | undefined;
   /**
    * The tables the newest auto-run lists as kept after a rename
    * (Reclaimer.reclaimRenamedTables), set by that run.
    */
   private keptTables: readonly KeptTable[] = [];
   /**
    * What the newest refreshes found of each incremental source's checks,
    * by content address, while one is unpassed (see noteIncrementalCheck).
    * In memory: after a restart, the next run that finds it again restores
    * it.
    */
   private incrementalChecks = new Map<string, IncrementalCheckState>();
   /** See {@link setUnprovenGenerations}. */
   private unprovenGenerations: readonly UnprovenGeneration[] = [];
   /**
    * A host owns this version's binding: a manifest it named bound, or its
    * instructed run committed (see Environment.isHostOwned). Never cleared:
    * a later clear leaves the version live, not back on this server's store.
    */
   private hostOwned = false;
   /**
    * Simulated materialization serves this package: its tables are
    * predicted, never built ({@link markSimulated}).
    */
   private simulated = false;
   /**
    * The simulated build bound now ({@link applySimulation}): what the
    * bind's reads answer for its tables, which do not exist.
    */
   private simulation: SimulatedBuild | undefined;
   /**
    * Simulated materialization left this package's `manifestLocation`
    * unbound and unfetched, so it serves live
    * ({@link markManifestSkippedUnderSimulation}).
    */
   private manifestSkippedUnderSimulation = false;
   /**
    * The sources this server's builds last failed, by sourceEntityId, with
    * why: each run adds its failures and clears the addresses it built.
    */
   private buildFailures: Record<string, { reason: string }> = {};
   /** {@link materializationDigest}, briefly kept for `/status` polls. */
   private digestMemo:
      | {
           key: readonly unknown[];
           at: number;
           digest: MaterializationDigest | undefined;
        }
      | undefined;
   private preaggregateEntityIdCache:
      | { plan: BuildPlan | null; ids: ReadonlySet<string> }
      | undefined;

   /** The binding over its life: bind, commit, lapse, retries, holds. */
   private readonly binding: BindingLifecycle;
   /** Each indexed dimension's reach (`recordIndexUpstreams`); unset before. */
   private indexEntries: IndexUpstreamsEntry[] | undefined;
   /** Each wire plan with its `indexes`, rendered once. */
   private indexedPlans = new WeakMap<BuildPlan, BuildPlan>();

   constructor(private readonly owner: PackageMaterializationOwner) {
      this.plan = new PlanLifecycle(owner, () => this.binding.publish());
      this.binding = new BindingLifecycle({
         owner,
         plan: this.plan,
         mode: () => this.snapshotMode(),
         destinationSchema: () => this.serveDestinationSchema,
         columns: warehouseColumns({
            plan: this.plan,
            connection: (name) => owner.connection(name),
            destinationConfig: () => this.serveDestinationConfig?.(),
            destinationSchema: (name) => this.serveDestinationSchema?.(name),
         }),
      });
      this.verdicts = new ServeVerdicts({
         plan: this.plan,
         packageName: () => owner.packageName(),
         environmentName: () => owner.environmentName?.(),
         models: () => owner.models(),
         publishedSurface: () => owner.publishedSurface(),
         snapshot: () => this.binding.servedSnapshot(),
         storageBindings: () => this.binding.servedStorageBindings(),
         databaseEntries: () => this.binding.servedDatabaseEntries(),
         contractVerdicts: () => this.binding.servedContractVerdicts(),
         deploymentFacts: () => this.deploymentFacts,
         destinationSchema: (name) => this.serveDestinationSchema?.(name),
         declarationOf: this.binding.declarationLookup,
         persistedViewBuildIDs: () => this.binding.persistedViewBuildIDs(),
      });
   }

   // ---- The plan (PlanLifecycle) ------------------------------------------

   getBuildPlan(): BuildPlan | null {
      return this.plan.buildPlan;
   }

   /** Whether the build plan could not be derived, so `getBuildPlan` says nothing. */
   isBuildPlanUnavailable(): boolean {
      return this.plan.failed;
   }

   /**
    * Record each fingerprinted `#(index)` dimension's reach against the plan
    * now in force (`plan/index_upstreams.ts`), by sourceID, so a re-derived
    * plan renders its own addresses. Returns the cause of each entry the
    * plan in force lists as `null`. Never throws: a reach that cannot be
    * computed is unknown.
    */
   recordIndexUpstreams(
      dimensions: readonly IndexedDimension[],
   ): IndexUpstreamsUnknown[] {
      const models = this.owner.models();
      try {
         this.indexEntries = indexReaches(dimensions, {
            modelDefOf: (modelPath) => models.get(modelPath)?.getModelDef(),
            plan: this.plan.buildPlan,
            compilerKeys: this.plan.compilerKeys,
            connectionDigests: this.plan.connectionDigests,
            declaredSource: (sourceID) => this.declaredSource(sourceID),
         });
      } catch {
         this.indexEntries = dimensions.map(
            ({ recorded: _, ...dimension }) => ({
               dimension,
               reach: { unknown: "threw" },
            }),
         );
      }
      this.indexedPlans = new WeakMap();
      return this.renderIndexes(this.plan.buildPlan ?? EMPTY_PLAN).unknown;
   }

   /**
    * `plan` with its `indexes` rendered against the plan in force; `plan`
    * as it is when no load recorded them (a dry run), which a host reads as
    * every index unknown.
    */
   withIndexUpstreams(plan: BuildPlan): BuildPlan {
      if (!this.indexEntries) return plan;
      let rendered = this.indexedPlans.get(plan);
      if (!rendered) {
         rendered = { ...plan, indexes: this.renderIndexes(plan).indexes };
         this.indexedPlans.set(plan, rendered);
      }
      return rendered;
   }

   /**
    * A sourceID's declaration in the model file its URL names, by its name
    * there; undefined when no model of the package declares it.
    */
   private declaredSource(
      sourceID: string,
   ): { struct: object; modelDef: ModelDef } | undefined {
      const at = splitSourceID(sourceID);
      if (!at) return undefined;
      let modelPath: string;
      try {
         modelPath = path
            .relative(
               path.resolve(this.owner.packagePath()),
               fileURLToPath(at.url),
            )
            .split(path.sep)
            .join("/");
      } catch {
         return undefined;
      }
      const modelDef = this.owner.models().get(modelPath)?.getModelDef();
      const struct = modelDef?.contents[at.name];
      return modelDef && struct && typeof struct === "object"
         ? { struct, modelDef }
         : undefined;
   }

   private renderIndexes(plan: BuildPlan): ReturnType<typeof renderIndexes> {
      return renderIndexes(this.indexEntries ?? [], plan, {
         resolvedConnections: new Set(Object.keys(this.plan.connectionDigests)),
         rollupBases: this.plan.rollupBases,
      });
   }

   /** See {@link PlanLifecycle.load}. */
   applyLoadBuildPlan(
      workerPlan: LoadPackageOutcome["buildPlan"],
   ): Promise<number | undefined> {
      return this.plan.load(workerPlan);
   }

   /** See {@link PlanLifecycle.markStale}. */
   markBuildPlanStale(changedConnections: Iterable<string> = []): void {
      this.plan.markStale(changedConnections);
   }

   lastBuildPlanRefreshFailedTransiently(): boolean {
      return this.plan.lastRefreshFailedTransiently();
   }

   isBuildPlanStale(): boolean {
      return this.plan.isStale();
   }

   /**
    * See {@link PlanLifecycle.refresh}; publishes the snapshot after. A plan
    * it derived is checked against the string capabilities read on this
    * thread ({@link BindingLifecycle.replanOnCapabilityChange}), as a load's is: a connection
    * edit's re-derivation runs in the load worker, which reads none, so it
    * judges every unbound upstream unread, and nothing else re-checks until
    * the next bind or load.
    */
   async refreshBuildPlan(
      derive: () => Promise<LoadPackageOutcome["buildPlan"]>,
      options: {
         retryFailed?: boolean;
         isStale?: () => boolean;
         keepOnFailure?: boolean;
      } = {},
   ): Promise<boolean> {
      const judged = this.plan.stringCapabilityReads;
      const derived = await this.plan.refresh(derive, options);
      if (derived && this.plan.stringCapabilityReads !== judged) {
         await this.binding.capabilitiesRead();
      }
      return derived;
   }

   /**
    * The sources the plan bindings are matched against refused for what it
    * read of the warehouse ({@link REREAD_REFUSALS}) that `planned`, a run's
    * own plan of this package, plans: the warehouse moved since this plan
    * was derived (a schema created after the load), so the run built tables
    * this plan would decline to serve until it is derived again. Sorted
    * sourceIDs; empty when the two agree.
    */
   refusalsPlannedBy(planned: ReadonlySet<string>): string[] {
      const refused = this.plan.servingPlan()?.refusedSources ?? {};
      return Object.entries(refused)
         .filter(
            ([sourceID, refusal]) =>
               REREAD_REFUSALS.has(refusal.reason) && planned.has(sourceID),
         )
         .map(([sourceID]) => sourceID)
         .sort();
   }

   /**
    * The containers the plan bindings are matched against refused sources
    * as `container_not_found` for (`PackagePlan.missingContainers`), each
    * once: what `Package.replanIfContainersAppeared` reads again. Empty when
    * it refused none so.
    */
   missingContainers(): TargetContainer[] {
      const refused = this.plan.servingPlan()?.refusedSources ?? {};
      const out = new Map<string, TargetContainer>();
      for (const [sourceID, target] of Object.entries(
         this.plan.missingContainers,
      )) {
         if (refused[sourceID]?.reason !== "container_not_found") continue;
         out.set(targetContainerKey(target), target);
      }
      return [...out.values()];
   }

   /** See {@link PlanLifecycle.whenCurrent}. */
   whenBuildPlanCurrent(timeoutMs?: number): Promise<void> {
      return this.plan.whenCurrent(timeoutMs);
   }

   /** See {@link PlanLifecycle.connectionNames}. */
   planConnectionNames(): ReadonlySet<string> | null {
      return this.plan.connectionNames();
   }

   // ---- Bindings and the snapshot -----------------------------------------

   /** See {@link BindingLifecycle.bindingState}. */
   bindingState(): ReturnType<BindingLifecycle["bindingState"]> {
      return this.binding.bindingState();
   }

   /** See {@link BindingLifecycle.holdBindingState}. */
   holdBindingState(state: ReturnType<BindingLifecycle["bindingState"]>): void {
      this.binding.holdBindingState(state);
   }

   /** See {@link BindingLifecycle.releaseBindingState}. */
   releaseBindingState(): void {
      this.binding.releaseBindingState();
   }

   /** See {@link BindingLifecycle.getBuildManifestEntries}. */
   getBuildManifestEntries(): BuildManifest["entries"] | undefined {
      return this.binding.getBuildManifestEntries();
   }

   /** See {@link BindingLifecycle.hasBoundTableNameManifest}. */
   hasBoundTableNameManifest(): boolean {
      return this.binding.hasBoundTableNameManifest();
   }

   /** See {@link BindingLifecycle.hasStorageServeBindings}. */
   hasStorageServeBindings(): boolean {
      return this.binding.hasStorageServeBindings();
   }

   /** See {@link BindingLifecycle.getFreshCompilerManifest}. */
   getFreshCompilerManifest(
      now: number = Date.now(),
   ): BuildManifest["entries"] | undefined {
      return this.binding.getFreshCompilerManifest(now);
   }

   /** Point every model's policy at this package's snapshot; idempotent. */
   wireServingResolvers(): void {
      this.owner.modelPolicy().setServingResolvers({
         snapshot: () => this.binding.servedSnapshot(),
         preaggregateEntityIds: () => this.getPreaggregateEntityIds(),
         materializedTables: () => this.verdicts.tableCatalog(),
         reportIncompatible: (handles) => this.binding.onIncompatible(handles),
      });
   }

   /**
    * What the package binds now, read live ({@link BoundTables}): what
    * `Package` and, through it, a run read of the bound tables.
    */
   boundTables(): BoundTables {
      return this.binding;
   }

   /** See {@link BindingLifecycle.reportIncompatible}. */
   reportIncompatible(handles: readonly string[]): void {
      this.binding.reportIncompatible(handles);
   }

   /** See {@link BindingLifecycle.snapshot}. */
   snapshot(): Snapshot {
      return this.binding.snapshot();
   }

   /**
    * The host port's `chainBuildText` for this package version: the text a
    * chained `storage=` build of the request's downstream compiles from,
    * written by the served copy of a model that declares it, the downstream's
    * own file first. Declines when no model of the package declares it.
    */
   chainBuildText(request: ChainBuildRequest): ChainBuildText {
      const declaringURL =
         splitSourceID(request.downstream.sourceID)?.url ?? "";
      const models = [...this.owner.models()].sort(
         ([a], [b]) =>
            Number(declaringURL.endsWith(`/${b}`)) -
            Number(declaringURL.endsWith(`/${a}`)),
      );
      for (const [, model] of models) {
         const text = model.chainBuildText(request);
         if (text !== undefined) return text;
      }
      return { declined: "no model of this package declares the downstream" };
   }

   /**
    * The `sourceEntityId`s pre-aggregation synthesized, read off the plan's
    * `origin` (never the rollup naming convention, which an author's source
    * could share). Memoized on plan identity; the plan is replaced wholesale.
    */
   private getPreaggregateEntityIds(): ReadonlySet<string> {
      const plan = this.plan.buildPlan;
      if (this.preaggregateEntityIdCache?.plan === plan) {
         return this.preaggregateEntityIdCache.ids;
      }
      const ids = new Set<string>();
      for (const source of Object.values(plan?.sources ?? {})) {
         if (isRollupOrigin(source.origin) && source.sourceEntityId) {
            ids.add(source.sourceEntityId);
         }
      }
      this.preaggregateEntityIdCache = { plan, ids };
      return ids;
   }

   /**
    * Record that `uri`'s manifest is bound. Asserted rather than derived from
    * the entry count (a bind may carry no database entries); called after both
    * tiers apply.
    */
   markManifestBound(uri: string, digest?: string): void {
      this.binding.markManifestBound(uri, digest);
      this.clearFailuresOfBoundTables();
   }

   /**
    * Forget the recorded build failure of each address a host's manifest
    * just bound a table for: that table is newer than the failed build.
    */
   private clearFailuresOfBoundTables(): void {
      this.noteRunOutcome(this.binding.boundAddresses(), {});
   }

   /** See {@link BindingLifecycle.markServingLive}. */
   markServingLive(): void {
      this.binding.markServingLive();
   }

   /**
    * Record that simulated materialization serves this package, so its
    * summary, digest and `/status` entry say `simulated` rather than
    * `local`. A published version or a host-owned one stays `published`.
    */
   markSimulated(): void {
      this.simulated = true;
   }

   /**
    * Take `build` as this package's simulated build: from now on the bind's
    * reads ({@link readDatabaseColumns}, {@link readStorageColumns}) answer
    * its predicted columns for every table, for the bind, the rebind from
    * the catalog and the retries alike, and the package's mode is
    * `simulated`. The caller binds `build`'s entries after.
    */
   applySimulation(build: SimulatedBuild): void {
      this.simulation = build;
      this.binding.readColumnsFrom(simulatedColumns(build));
      this.markSimulated();
   }

   /** Each simulated table's facts, by its content address. */
   private simulatedFacts(
      build: SimulatedBuild,
   ): ReadonlyMap<string, MaterializationSummary["items"][number]["facts"]> {
      return new Map(
         [...build.tables].map(([address, table]) => [
            address,
            [...table.facts],
         ]),
      );
   }

   /** The simulated build bound now, when simulation serves this package. */
   simulatedBuild(): SimulatedBuild | undefined {
      return this.simulation;
   }

   /**
    * Record that simulated materialization left this package's
    * `manifestLocation` unbound, its manifest never fetched: it serves live,
    * and says why in a `simulation-manifest-bound` warning.
    */
   markManifestSkippedUnderSimulation(): void {
      this.manifestSkippedUnderSimulation = true;
      this.markServingLive();
   }

   /** Record that a host owns this version's binding ({@link hostOwned}). */
   markHostOwned(): void {
      this.hostOwned = true;
   }

   /** Whether a host owns this version's binding ({@link hostOwned}). */
   isHostOwned(): boolean {
      return this.hostOwned;
   }

   /** See {@link BindingLifecycle.markManifestBindFailed}. */
   markManifestBindFailed(): void {
      this.binding.markManifestBindFailed();
   }

   /** See {@link BindingLifecycle.bindCompiled}. */
   bindCompiled(update: BindUpdate): Promise<void> {
      return this.binding.bindCompiled(update);
   }

   /** See {@link BindingLifecycle.bind}. */
   bind(update: BindUpdate): void {
      this.binding.bind(update);
   }

   /** See {@link BindingLifecycle.recordManifestBound}. */
   recordManifestBound(key: string): void {
      this.binding.recordManifestBound(key);
   }

   /** See {@link BindingLifecycle.manifestRebindUnchanged}. */
   manifestRebindUnchanged(key: string): boolean {
      return this.binding.manifestRebindUnchanged(key);
   }

   /** See {@link BindingLifecycle.hasUnreadDatabaseTables}. */
   hasUnreadDatabaseTables(): boolean {
      return this.binding.hasUnreadDatabaseTables();
   }

   /**
    * The package is released: no timer, retry or capability read outlives
    * it ({@link BindingLifecycle.dispose}).
    */
   dispose(): void {
      this.binding.dispose();
   }

   /** See {@link BindingLifecycle.readDatabaseColumns}. */
   readDatabaseColumns(
      entries: FreshnessManifest,
      trigger?: TableReadTrigger,
   ): Promise<ReadonlyMap<string, ObservedColumns>> {
      return this.binding.readDatabaseColumns(entries, trigger);
   }

   /** See {@link BindingLifecycle.holdCarriedToContracts}. */
   holdCarriedToContracts(
      prior: Readonly<Record<string, ManifestEntry>>,
      site?: StoredTableSite,
      options: { budgetMs?: number; signal?: AbortSignal } = {},
   ): Promise<CarriedHold> {
      return this.binding.holdCarriedToContracts(prior, site, options);
   }

   /** See {@link BindingLifecycle.incompatibleTables}. */
   incompatibleTables(
      prior?: Readonly<Record<string, ManifestEntry>>,
   ): ReadonlySet<string> {
      return this.binding.incompatibleTables(prior);
   }

   /** See {@link BindingLifecycle.readStorageColumns}. */
   readStorageColumns(
      entries: Record<string, ManifestEntry>,
      site?: StoredTableSite,
      trigger?: TableReadTrigger,
   ): Promise<ReadonlyMap<string, ObservedColumns>> {
      return this.binding.readStorageColumns(entries, site, trigger);
   }

   /** See {@link BindingLifecycle.forgetKeyUniqueness}. */
   forgetKeyUniqueness(sourceEntityIds: Iterable<string>): void {
      this.binding.forgetKeyUniqueness(sourceEntityIds);
   }

   /** See {@link BindingLifecycle.pushServedCopyContextToModels}. */
   pushServedCopyContextToModels(): void {
      this.binding.pushServedCopyContextToModels();
   }

   /** See {@link BindingLifecycle.recordStringCapabilitiesAtLoad}. */
   recordStringCapabilitiesAtLoad(): Promise<void> {
      return this.binding.recordStringCapabilitiesAtLoad();
   }

   /** See {@link BindingLifecycle.upstreamStringCapability}. */
   upstreamStringCapability(
      sourceID: string,
   ): Promise<UpstreamStringCapability> {
      return this.binding.upstreamStringCapability(sourceID);
   }

   /**
    * How a serve binding names a destination's schema, so it reads the table
    * where the build wrote it. Absent, every destination is `main`.
    */
   setServeDestinationSchema(
      resolver: (destinationName: string) => string | undefined,
   ): void {
      this.serveDestinationSchema = resolver;
   }

   /**
    * Give the package the environment's deployment facts its publish warnings
    * read, read live on every package read, so a destination configured
    * after the load clears its warning with no reload.
    */
   setDeploymentFacts(facts: DeploymentFacts): void {
      this.deploymentFacts = facts;
   }

   /**
    * Set the connections stored tables are read through: the environment's
    * storage destinations, kept apart from the package's own MalloyConfig so
    * no author model can reach a destination. Absent ⇒ queries serve live.
    */
   setServeDestinationConfig(provider: () => MalloyConfig): void {
      this.serveDestinationConfig = provider;
      this.pushServeDestinationConfigToModels();
   }

   pushServeDestinationConfigToModels(): void {
      if (!this.serveDestinationConfig) return;
      for (const model of this.owner.models().values()) {
         model.setServeDestinationConfig(this.serveDestinationConfig);
      }
   }

   /** Drop every model's compiled serving legs, when its destinations are replaced. */
   invalidateCompiledLegs(): void {
      for (const model of this.owner.models().values()) {
         model.invalidateCompiledLegs();
      }
   }

   // ---- Verdicts (ServeVerdicts) ------------------------------------------

   /** See {@link ServeVerdicts.verdicts}. */
   serveVerdicts(
      views?: ReadonlyMap<string, ViewServeVerdict[]>,
   ): ServeVerdict[] {
      return this.withAsOfBuild(this.verdicts.verdicts(views));
   }

   // ---- The materialization summary ---------------------------------------

   /**
    * Record a run's outcome for the summary: the addresses it built clear
    * any failure recorded for them, and its failures are recorded.
    */
   noteRunOutcome(
      built: Iterable<string>,
      failures: Readonly<Record<string, { reason: string }>>,
   ): void {
      const next = { ...this.buildFailures };
      for (const sourceEntityId of built) delete next[sourceEntityId];
      for (const [sourceEntityId, failure] of Object.entries(failures)) {
         next[sourceEntityId] = { reason: failure.reason };
      }
      this.buildFailures = next;
   }

   /**
    * How this package's tables came to be: `published` for a published
    * version or one a host owns, `simulated` for a package simulated
    * materialization serves ({@link markSimulated}), `local` for a package
    * this server builds in place.
    */
   materializationMode(): MaterializationSummary["mode"] {
      if (this.owner.versionId() !== undefined || this.hostOwned) {
         return "published";
      }
      return this.simulated ? "simulated" : "local";
   }

   /**
    * The mode the snapshot carries for every query that pins it: `simulated`
    * whenever simulation serves this package, so a routed answer's SQL never
    * runs, else {@link materializationMode}. A test's owner that names no
    * version leaves the mode unknown, never simulated.
    */
   private snapshotMode(): MaterializationSummary["mode"] | undefined {
      if (this.simulated) return "simulated";
      return typeof this.owner.versionId === "function"
         ? this.materializationMode()
         : undefined;
   }

   /**
    * One row per materialized item; undefined when it materializes nothing.
    * With `draft`, a plan a compile derived from files not yet served: its
    * items are judged against the tables bound here and this server's build
    * failures, by the same addresses, and serving is not judged.
    */
   materializationSummary(
      draft?: MaterializationSummaryInput["plan"],
      verdicts?: ServeVerdict[],
   ): MaterializationSummary | undefined {
      const storage = new Map<
         string,
         { destinationName: string; tablePath?: string }
      >();
      for (const binding of this.binding.storageServeBindings()) {
         for (const sourceID of binding.sourceIDs ?? []) {
            storage.set(sourceID, {
               destinationName: binding.destinationName,
               tablePath: binding.tablePath,
            });
         }
      }
      const summary = materializationSummary({
         plan: draft ?? {
            plan: this.plan.buildPlan,
            persistedViews: this.plan.persistedViews,
            refusedRollups: this.plan.refusedRollups,
         },
         mode: this.materializationMode(),
         ...(draft === undefined && {
            verdicts: verdicts ?? this.serveVerdicts(),
         }),
         bound: {
            database: this.binding.boundDatabaseEntries() ?? {},
            storage,
         },
         failures: this.buildFailures,
         ...(draft === undefined && this.simulation
            ? { simulatedFacts: this.simulatedFacts(this.simulation) }
            : {}),
      });
      return summary && this.callerVisible(summary);
   }

   /**
    * {@link materializationSummary} as a package's serving state carries it,
    * over `verdicts` the caller already computed: only the items `/status`
    * may name (on the package's published surface), with the rest counted
    * in `hiddenItems`, as the `/status` digest counts them.
    */
   servingSummary(
      verdicts: ServeVerdict[],
   ): MaterializationSummary | undefined {
      const summary = this.materializationSummary(undefined, verdicts);
      if (!summary) return undefined;
      const items = summary.items.filter(this.onPublishedSurface());
      return {
         ...summary,
         items,
         hiddenItems: summary.items.length - items.length,
      };
   }

   /**
    * `summary` as a caller may read it, on every surface: each `sourceID`
    * package-relative, and every message, fix and fact naming the package's
    * files package-relative and no other place the server keeps anything (a
    * build failure's text can quote either).
    */
   private callerVisible(
      summary: MaterializationSummary,
   ): MaterializationSummary {
      const packagePath = this.owner.packagePath();
      const visible = (text: string) => callerVisibleText(text, packagePath);
      return {
         ...summary,
         items: summary.items.map((item) => ({
            ...item,
            sourceID: visible(
               packageRelativeSourceID(packagePath, item.sourceID),
            ),
            ...(item.message !== undefined && {
               message: visible(item.message),
            }),
            ...(item.fixes && { fixes: item.fixes.map(visible) }),
            ...(item.readsThrough && {
               readsThrough: {
                  ...item.readsThrough,
                  sourceID: visible(
                     packageRelativeSourceID(
                        packagePath,
                        item.readsThrough.sourceID,
                     ),
                  ),
               },
            }),
            ...(item.facts && {
               facts: item.facts.map((f) => ({
                  ...f,
                  value: visible(f.value),
               })),
            }),
         })),
      };
   }

   /**
    * Whether an item may be named to an unauthenticated `/status` poll: it is
    * reached by a name on the package's published surface (a source, a
    * view's source, a rollup's base, a named query). Everything is, when the
    * package curates nothing.
    */
   private onPublishedSurface(): (item: MaterializationItem) => boolean {
      const surface = this.owner.publishedSurface();
      // No surface: the package curates nothing, or declares
      // `queryableSources: "all"`. Every source is then queryable by name,
      // so naming every item tells a poll nothing it could not query.
      if (surface === undefined) return () => true;
      const exported = this.exportedDeclarations(surface);
      return (item) => {
         const root =
            item.kind === "view" || item.kind === "rollup"
               ? item.source
               : item.name;
         return (
            root !== undefined &&
            item.modelPath !== undefined &&
            exported.has(`${root}@${item.modelPath}`)
         );
      };
   }

   /**
    * Each name the published surface exports, as `name@file` with the file
    * that declares it: a hidden source that shares an exported source's name
    * in another file is not on the surface.
    */
   private exportedDeclarations(
      surface: { modelPath: string; names: string[]; queries?: string[] }[],
   ): Set<string> {
      const root = this.owner.packagePath();
      const models = this.owner.models();
      const exported = new Set<string>();
      for (const { modelPath, names, queries } of surface) {
         const contents = models.get(modelPath)?.getModelDef()?.contents;
         for (const name of [...names, ...(queries ?? [])]) {
            const url = (
               contents?.[name] as { location?: { url?: string } } | undefined
            )?.location?.url;
            let file = modelPath;
            if (url?.startsWith("file:")) {
               try {
                  file = path
                     .relative(root, fileURLToPath(url))
                     .split(path.sep)
                     .join("/");
               } catch {
                  // Not a file this package holds: named by its model.
               }
            }
            exported.add(`${name}@${file}`);
         }
      }
      return exported;
   }

   /**
    * {@link materializationSummary} as `/status` carries it. Kept for a few
    * seconds while the plan, the bindings and the failures stand, since a
    * control plane polls it and a verdict's freshness moves only with time.
    */
   materializationDigest(): MaterializationDigest | undefined {
      const key = [
         this.plan.buildPlan,
         this.snapshot(),
         this.buildFailures,
         this.materializationMode(),
      ];
      const now = Date.now();
      const memo = this.digestMemo;
      if (
         memo &&
         now - memo.at < DIGEST_TTL_MS &&
         memo.key.every((part, i) => part === key[i])
      ) {
         return memo.digest;
      }
      const summary = this.materializationSummary();
      const digest = summary
         ? materializationDigest(summary, this.onPublishedSurface())
         : undefined;
      this.digestMemo = { key, at: now, digest };
      return digest;
   }

   /** See {@link ServeVerdicts.preview}. */
   async previewServeVerdicts(): Promise<ServeVerdict[]> {
      return this.withAsOfBuild(await this.verdicts.preview());
   }

   /**
    * A verdict that serves a table stored as of its build says so in its
    * message: its answers are as of its last build, not of each query.
    */
   private withAsOfBuild(verdicts: ServeVerdict[]): ServeVerdict[] {
      const asOfBuild = this.plan.asOfBuild;
      return verdicts.map((v) =>
         v.verdict === "serves" && asOfBuild[v.sourceID]
            ? {
                 ...v,
                 message:
                    `${v.message} Its answers are as of its last build, ` +
                    `since its relation reads the current time; it is ` +
                    `rebuilt on every run.`,
              }
            : v,
      );
   }

   // ---- Warnings and publish rejections (package_warnings.ts) -------------

   /**
    * Every materialization warning family the package's warnings list, in
    * the order they ride there, with the package's own annotation near-misses
    * (`nearMisses`, Package.annotationNearMissWarnings) right after the
    * annotation findings, where they always rode.
    */
   warnings(nearMisses: readonly ApiPackageWarning[]): ApiPackageWarning[] {
      return [
         ...this.dataInliningWarnings(),
         ...this.storedColumnTypeWarnings(),
         ...this.nativeSchemaWarnings(),
         ...this.databaseTableUnreadWarnings(),
         ...this.storedStringsCompareUnknownWarnings(),
         ...this.servedCopyWarnings(),
         ...this.gateJoinFreshnessWarnings(),
         ...this.repeatedJoinOneKeyWarnings(),
         ...this.lateRowWarnings(),
         ...this.simulationManifestWarnings(),
         ...this.incrementalCheckWarnings(),
         ...this.unprovenGenerationWarnings(),
         ...this.keptTableWarnings(),
         ...this.annotationFindingWarnings(),
         ...nearMisses,
         ...this.persistRefusalWarnings(),
         ...this.asOfBuildWarnings(),
         // One verdict pass: unreachable, and the deployment facts.
         ...this.verdictWarnings(),
      ];
   }

   annotationFindingWarnings(): ApiPackageWarning[] {
      return warnings.annotationFindingWarnings(this.plan.annotationFindings);
   }

   /** The refusal warnings a planner's finding made (see annotationFindingWarnings). */
   findingRefusalWarnings(): ApiPackageWarning[] {
      return this.persistRefusalWarnings(
         (id) => id in this.plan.refusalNotices,
      );
   }

   /** The tables the newest auto-run lists as kept after a rename. */
   setKeptTables(tables: readonly KeptTable[]): void {
      this.keptTables = tables;
   }

   private keptTableWarnings(): ApiPackageWarning[] {
      return warnings.keptTableWarnings(this.plan.buildPlan, this.keptTables);
   }

   /**
    * What a run found of a source's incremental check: a finding that is not
    * `passed` is kept, and warned of, until that check passes.
    */
   noteIncrementalCheck(
      sourceEntityId: string,
      finding: IncrementalCheckFinding,
   ): void {
      const state = { ...this.incrementalChecks.get(sourceEntityId) };
      if (finding.outcome === "passed") delete state[finding.check];
      else state[finding.check] = finding;
      if (Object.keys(state).length === 0) {
         this.incrementalChecks.delete(sourceEntityId);
      } else {
         this.incrementalChecks.set(sourceEntityId, state);
      }
   }

   /** See package_warnings.ts, `incrementalCheckWarnings`. */
   private incrementalCheckWarnings(): ApiPackageWarning[] {
      return warnings.incrementalCheckWarnings(
         this.plan.buildPlan,
         this.incrementalChecks,
      );
   }

   /** The extensions the newest run could not prove a parent build for. */
   setUnprovenGenerations(list: readonly UnprovenGeneration[]): void {
      this.unprovenGenerations = list;
   }

   /** See package_warnings.ts, `unprovenGenerationWarnings`. */
   unprovenGenerationWarnings(): ApiPackageWarning[] {
      return warnings.unprovenGenerationWarnings(
         this.plan.buildPlan,
         this.unprovenGenerations,
      );
   }

   /** See package_warnings.ts, `simulationManifestWarnings`. */
   simulationManifestWarnings(): ApiPackageWarning[] {
      return warnings.simulationManifestWarnings(
         this.manifestSkippedUnderSimulation,
      );
   }

   /** See package_warnings.ts, `lateRowWarnings`. */
   private lateRowWarnings(): ApiPackageWarning[] {
      return warnings.lateRowWarnings(
         this.plan.buildPlan,
         this.binding.boundLateRows(),
      );
   }

   repeatedJoinOneKeyWarnings(): ApiPackageWarning[] {
      return warnings.repeatedJoinOneKeyWarnings(
         this.plan.buildPlan,
         this.binding.boundDatabaseEntries(),
         this.binding.storageServeBindings(),
      );
   }

   persistRefusalWarnings(
      only?: (sourceID: string) => boolean,
   ): ApiPackageWarning[] {
      return warnings.persistRefusalWarnings(
         this.plan.buildPlan,
         this.plan.refusedRollups,
         this.plan.materializePlans,
         this.plan.refusalNotices,
         only,
      );
   }

   /** See package_warnings.ts, `asOfBuildWarnings`. */
   private asOfBuildWarnings(): ApiPackageWarning[] {
      return warnings.asOfBuildWarnings(
         this.plan.asOfBuild,
         this.plan.persistedViews,
      );
   }

   /** The `ducklake-data-inlining-on` warnings, read live from the facts. */
   private dataInliningWarnings(): ApiPackageWarning[] {
      const facts = this.deploymentFacts;
      if (!facts?.dataInliningLimit) return [];
      return warnings.dataInliningWarnings(this.plan.buildPlan, (name) =>
         facts.dataInliningLimit?.(name),
      );
   }

   /** Memo for {@link gateJoinFreshnessWarnings}, by the plan it judged. */
   private gateJoinFreshnessMemo:
      | { plan: unknown; eligibility: unknown; warnings: ApiPackageWarning[] }
      | undefined;

   /**
    * `gate-field-through-join-no-freshness`: a database table over a gated
    * source, read past its gate, whose gate field reads through a join the
    * table bakes in, with no freshness window falling back to live
    * (`plan/gate_join_freshness.ts`). Memoized per plan: the status poll
    * reads it.
    */
   private gateJoinFreshnessWarnings(): ApiPackageWarning[] {
      const plan = this.plan.buildPlan;
      const eligibility = this.plan.databaseSourceEligibility;
      const memo = this.gateJoinFreshnessMemo;
      if (memo?.plan === plan && memo.eligibility === eligibility) {
         return memo.warnings;
      }
      const maps = [...this.owner.models()].flatMap(([modelPath, model]) => {
         const def = model.getModelDef();
         return def ? [[modelPath, SourceMap.of(def)] as const] : [];
      });
      const warnings = gateJoinFreshnessWarnings(
         eligibility,
         plan,
         this.plan.materializePlans,
         maps,
      );
      this.gateJoinFreshnessMemo = { plan, eligibility, warnings };
      return warnings;
   }

   servedCopyWarnings(): ApiPackageWarning[] {
      const materialized = this.plan.materializePlans;
      const buildPlan = this.plan.buildPlan;
      const planned = buildPlan?.sources ?? {};
      // Whether the author wrote `storage=` on a source, by sourceID:
      // undefined for one this package plans no table of.
      const writes = (sourceID: string): boolean | undefined =>
         Object.hasOwn(materialized, sourceID)
            ? materialized[sourceID].persist.storage !== undefined
            : Object.hasOwn(planned, sourceID)
              ? planned[sourceID].annotationFields?.storage !== undefined
              : undefined;
      // Any source the package stores: a `#(materialize)` one, or a
      // `#@ persist` one written by its author (not a rollup or a generated
      // build source, whose `storage=` the planner wrote). With no plan yet,
      // nothing says the destination was placed, so it is taken as written.
      const anyWrites = () =>
         !buildPlan ||
         Object.values(materialized).some(
            (m) => m.persist.storage !== undefined,
         ) ||
         Object.values(planned).some(
            (s) =>
               (s.origin ?? "persist") === "persist" &&
               s.annotationFields?.storage !== undefined,
         );
      return warnings.servedCopyWarnings(
         this.owner.models(),
         (sourceID) => Object.hasOwn(materialized, sourceID),
         (problem) =>
            (problem.storedSourceID !== undefined
               ? writes(problem.storedSourceID)
               : undefined) ?? anyWrites(),
      );
   }

   storedColumnTypeWarnings(): ApiPackageWarning[] {
      return warnings.storedColumnTypeWarnings(
         this.owner.models(),
         this.binding.typeFindings(),
      );
   }

   /** See {@link BindingLifecycle.storedStringsCompareUnknownWarnings}. */
   storedStringsCompareUnknownWarnings(): ApiPackageWarning[] {
      return this.binding.storedStringsCompareUnknownWarnings();
   }

   /** See {@link BindingLifecycle.databaseTableUnreadWarnings}. */
   databaseTableUnreadWarnings(): ApiPackageWarning[] {
      return this.binding.databaseTableUnreadWarnings();
   }

   private nativeSchemaWarnings(): ApiPackageWarning[] {
      return warnings.nativeSchemaWarnings(
         this.snapshot().bindings,
         this.owner.models(),
         this.plan.materializePlans,
      );
   }

   /** The publish warnings a serve verdict carries, from one verdict pass. */
   verdictWarnings(): ApiPackageWarning[] {
      return warnings.verdictWarnings(this.serveVerdicts());
   }

   /** Legal-but-probably-unintended incremental declarations, as warnings. */
   incrementalPolicyAdvisories(): ApiPackageWarning[] {
      return incrementalPolicyAdvisories(this.plan.incrementalPolicySources);
   }

   /** See `persistencePolicyWarnings` in package_warnings.ts. */
   persistencePolicyWarnings(): string[] {
      return warnings.persistencePolicyWarnings(
         this.plan.buildPlan,
         this.owner.metadata(),
      );
   }

   /** The {@link persistencePolicyWarnings}, one per line, or "" if valid. */
   formatInvalidPersistencePolicy(): string {
      return this.persistencePolicyWarnings().join("\n");
   }

   /**
    * Every invalid materialization annotation, one per line with its code, or
    * "" when there is none: every `malformed` finding, and two sources an
    * author's names put on one table.
    * Each fails the publish AND the load, on every path: an invalid annotation
    * is the author's to fix, never something to serve around. A valid
    * annotation Publisher cannot build is a `*-not-built` warning instead.
    */
   formatInvalidAnnotations(): string {
      return [
         ...invalidFindingLines(this.plan.annotationFindings),
         ...collisionGateLines(this.persistenceCollisions()),
      ].join("\n");
   }

   /**
    * The load gate's text, or "" when the package is valid: the one text
    * (plan/load_gate_text.ts) over this load's plan, its models' own lines
    * and the raw text's `name=` problems, the same a run over the files, a
    * re-derivation and a package compile read off the plan they derive.
    */
   loadGateText(nameProblems: readonly PersistNameProblem[]): string {
      return loadGateText(
         {
            plan: this.plan.buildPlan,
            annotationFindings: this.plan.annotationFindings,
            incrementalDeclarations: this.plan.incrementalDeclarations,
            materializePlans: this.plan.materializePlans,
            persistedViews: this.plan.persistedViews,
            modelGateLines: {
               nearMiss: this.nearMissLines(),
               nameProblems: [...nameProblems],
            },
         },
         {
            versionScoped: this.plan.versionOwnsTables(),
         },
      );
   }

   /**
    * Every table the plan holds or refused, named as its author wrote it,
    * with the model-level definitions it is built over and, for a view or a
    * named query, the text whose SQL is its own: what a check of what each
    * stores reads (extracts/extract_reader_stored.ts). Empty with no plan.
    */
   storedSubjects(): StoredSubject[] {
      const plan = this.plan.buildPlan;
      if (!plan) return [];
      const views = this.plan.persistedViews;
      const rollups = this.plan.refusedRollups;
      const bases = this.plan.rollupBases;
      const models = this.owner.models();
      const contentsOf = (modelPath: string) =>
         (models.get(modelPath)?.getModelDef()?.contents ?? {}) as Record<
            string,
            unknown
         >;
      const lineOf = (def: unknown): number | undefined => {
         const line = (
            def as { location?: { range?: { start?: { line?: unknown } } } }
         )?.location?.range?.start?.line;
         return typeof line === "number" ? line : undefined;
      };
      const subject = (
         sourceID: string,
         entry: {
            name: string;
            modelPath?: string | null;
            origin?: string | null;
            sql?: string | null;
         },
         record: unknown,
         base?: string | null,
      ): StoredSubject => {
         const modelPath = entry.modelPath ?? "";
         const contents = contentsOf(modelPath);
         const origin = entry.origin ?? undefined;
         if (origin === "view") {
            // Its build source, `<source>__<view>__view` (plan/persisted_view.ts).
            const named = views[sourceID] ?? {
               sourceName: entry.name.replace(/__[^_].*$/, ""),
               viewName: entry.name.replace(/^.*?__(.*)__view$/, "$1"),
            };
            const fields = (
               contents[named.sourceName] as {
                  fields?: { name?: string; as?: string }[];
               }
            )?.fields;
            const view = fields?.find(
               (f) => (f.as ?? f.name) === named.viewName,
            );
            return {
               name: named.viewName,
               modelPath,
               line: lineOf(view) ?? lineOf(contents[named.sourceName]),
               origin,
               definitions: [named.sourceName],
               ...(entry.sql ? { ownSql: entry.sql } : {}),
               ownQuery: `run: ${quoted(named.sourceName)} -> ${quoted(named.viewName)}`,
               record,
            };
         }
         if (origin === "query") {
            // Its build source, `<query>__query`.
            const query = entry.name.replace(/__query$/, "");
            return {
               name: query,
               modelPath,
               line: lineOf(contents[query]),
               origin,
               definitions: [query],
               ...(entry.sql ? { ownSql: entry.sql } : {}),
               ownQuery: `run: ${quoted(query)}`,
               record,
            };
         }
         if (origin === "rollup" || origin === "preaggregate") {
            // A rollup refused before it was planned (`upstream_unread`) has
            // no record of its base but its generated name,
            // `<base>__rollup__…` (plan/rollup_plan.ts `rollupName`).
            const at = entry.name.lastIndexOf("__rollup__");
            const baseName =
               base ??
               rollups[sourceID]?.baseSourceName ??
               bases[sourceID] ??
               (at > 0 ? entry.name.slice(0, at) : undefined);
            return {
               name: baseName ?? entry.name,
               modelPath,
               line: lineOf(contents[baseName ?? ""]),
               origin,
               definitions: baseName ? [baseName] : [],
               record,
            };
         }
         return {
            name: entry.name,
            modelPath,
            line: lineOf(contents[entry.name]),
            origin,
            definitions: [entry.name],
            record,
         };
      };
      return [
         ...Object.entries(plan.sources ?? {}).map(([sourceID, s]) =>
            subject(sourceID, s, s, s.preaggregate?.baseSourceName),
         ),
         ...Object.entries(plan.refusedSources ?? {}).map(([sourceID, r]) =>
            subject(sourceID, r, r),
         ),
      ];
   }

   /** Each model's misspelled materialization routes, one line each. */
   nearMissLines(): string[] {
      return [...this.owner.models()].flatMap(([modelPath, model]) =>
         nearMissGateLines(modelPath, model.annotationNearMisses?.() ?? []),
      );
   }

   /**
    * Within-package persist-target COLLISIONS: distinct sources resolving to
    * one physical table in one destination, where each build would overwrite
    * the other. A publish and load refusal; none is served from the shared
    * table.
    */
   persistenceCollisionWarnings(): string[] {
      return this.persistenceCollisions().map((c) => c.message);
   }

   private persistenceCollisions(): ReturnType<typeof planCollisions> {
      if (!this.plan.buildPlan) return [];
      return planCollisions(
         this.plan.buildPlan,
         this.plan.materializePlans,
         this.plan.versionOwnsTables(),
      );
   }
}
/** A name as Malloy text, backquoted. */
const quoted = (name: string) =>
   `\`${name.replace(/\\/g, "\\\\").replace(/`/g, "\\`")}\``;
