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

import { connectionConfigNamed } from "../connections/connection_type";
import { UPSTREAM_CHECK_INCOMPLETE } from "./domain/omitted_sources";
import { mkSourceID, parseSourceID } from "../core/source_identity";
import type { SimulatedBuild } from "./simulated_build";
import { packageRelativeSourceID } from "./text/read_text";
import * as path from "path";
import {
   type TargetContainer,
   targetContainerKey,
   type TargetContainerReadings,
} from "./domain/target_containers";
import { containersToRead, containerWarnings } from "./plan/container_warnings";
import type { Connection, MalloyConfig, ModelDef } from "@malloydata/malloy";
import { components } from "../../api";
import { callerVisibleText } from "../../package_relative_text";
import { logger } from "../../logger";
import { outsideQueryPin } from "../extracts/extract_pin";
import { errorCodeOf } from "../../error_code";
import { BuildPlanRefreshingError } from "../../errors";
import { redactSecrets } from "../../redaction";
import {
   materializationDigest,
   extractBoundKey,
   materializationSummary,
   type MaterializationDigest,
   type MaterializationItem,
   type MaterializationSummary,
   type MaterializationSummaryInput,
} from "./materialization_summary";
import type { VersionContract } from "../inputs/contract";
import type { Model } from "../package/model";
import type { PackageModelPolicy } from "../model/model_policy";
import type { BuildPlanPackage } from "./domain/plan_input";
import {
   collisionGateLines,
   freshnessGateFindings,
   freshnessGateLines,
   invalidFindingLines,
   loadGateText,
   nearMissGateLines,
   planCollisions,
} from "./plan/load_gate_text";
import { indexFreshnessFactsOf } from "../core/annotations/annotation_facts";
import type { FreshnessCheckFinding } from "./plan/freshness_checks";
import { incrementalPolicyAdvisories } from "./plan/incremental_policy";
import type { PersistNameProblem } from "./domain/package_plan";
import type { PlannedExtract } from "./domain/extract_generation";
import { entryGeneration } from "./domain/generation";
import type { Snapshot, WrittenSaves } from "./domain/binding";
import { nativeSchemaNotices } from "./serve/native_schema_notices";
import type { BoundVersion } from "./bind_version";
import {
   type AskedStrings,
   type StringAnswer,
   stringCapabilitiesFrom,
   stringQuestions,
} from "./serve/string_answers";
import {
   recordStringCapabilities,
   stringCapabilitiesOf,
} from "./serve/source_capability";
import type { ModelFacts } from "../model/version_facts";
import { manifestUnreadWhy, type ServeVerdict } from "./serve/serve_verdict";
import { withDeclaredFreshness } from "./domain/freshness";
import type {
   FreshnessFacts,
   IndexFreshnessFact,
} from "./domain/freshness_facts";
import { tableFreshnessStatus } from "./freshness_status";
import { getMaterializationSchedulerConfig } from "../../config";
import * as warnings from "./package_warnings";
import type { IncrementalCheckState } from "./package_warnings";
import type { IncrementalCheckFinding } from "./domain/incremental";
import { PlanLifecycle } from "./plan_lifecycle";
import type {
   IndexedDimension,
   IndexUpstreamsEntry,
   IndexUpstreamsUnknown,
   WorkerIndexReach,
} from "./domain/index_upstreams";
import {
   declaredSourceIn,
   type IndexedField,
   indexedDataIdentity,
   fieldsReadAny,
   indexReachesYielding,
   renderIndexes,
   rootReachKey,
   workerRootReaches,
} from "./plan/index_upstreams";
import {
   type CopiesAsIfBuilt,
   type DeploymentFacts,
   ServeVerdicts,
   type VersionTables,
} from "./serve_verdicts";
import { SourceMap } from "./text/source_map";
import { gateJoinFreshnessWarnings } from "./plan/gate_join_freshness";
import { servedFreshnessIndex } from "./run/freshness_stamp";
import { scheduledVersions, scopeOf } from "./run/schedule_eligibility";
import type { KeptTable } from "./domain/types";
import { type UnprovenGeneration } from "./domain/incremental";
import { splitManifestEntries } from "./run/manifest_loader";
import { readableManifestLocation } from "../package_sources/https_fetch";
import { isRollupOrigin } from "./domain/table_plans";
import type {
   BuildPlan,
   FreshnessManifest,
   ManifestEntry,
} from "./domain/types";

type ApiPackage = components["schemas"]["Package"];
type ApiPackageWarning = NonNullable<ApiPackage["warnings"]>[number];

/** A plan that plans nothing, as the build-plan route answers for none. */
const EMPTY_PLAN: BuildPlan = { graphs: [], sources: {} };

/** The one plan's base for a package that declares no stored table. */
const EMPTY_SERVED_PLAN: BuildPlan = Object.freeze({
   graphs: [],
   sources: {},
   refusedSources: {},
   omittedSources: [],
   omittedFiles: [],
});

import type { BoundTables, StoredEntriesOnly } from "./host";
import {
   BindingLifecycle,
   askStringsLogged,
   type BindUpdate,
   REREAD_REFUSALS,
   simulatedColumns,
   warehouseColumns,
} from "./binding_lifecycle";
import { diskFile } from "../core/compile_root";

export { toTableNameManifest } from "./binding_lifecycle";

/** What a {@link PackageMaterialization} reads of the package that holds it. */
export interface PackageMaterializationOwner {
   packageName(): string;
   /** The environment that holds the package, for the logs. */
   environmentName?(): string | undefined;
   versionId(): string | undefined;
   /** The published version's input contract, which its compiles answer from. */
   inputContract?(): VersionContract | undefined;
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
   /**
    * Whether `entries` bind a generation of `extract` that its readers
    * accept (the extract binding's own check). Absent: no extract reads as
    * bound.
    */
   extractGenerationBound?(
      entries: readonly ManifestEntry[],
      extract: PlannedExtract,
   ): boolean;
   /** A read or a build found the tables at `addresses` altered: they are to be bound anew. */
   incompatibleFound?(addresses: readonly string[]): void;
   /** Of a version that keeps no model in memory: see `ServeVerdictsHost`. */
   copiesAsIfBuilt?(): Promise<CopiesAsIfBuilt>;
}

/** How long a `/status` digest is reused while what it reads stands. */
const DIGEST_TTL_MS = 5_000;

/** How long a run waits to know how its sources compare strings: then it reads no table that needs it. */
const STRINGS_TIMEOUT_MS = 15_000;

/**
 * The plan lifecycle's members a caller outside `Package` reaches, through
 * `Package.materialization().plan`. The rest (load, mark stale, the setters
 * a load writes) is `Package`'s alone.
 */
export const PLAN_VIEW_MEMBERS = [
   "connectionNames",
   "isStale",
   "lastRefreshFailedTransiently",
   "refresh",
   "whenCurrent",
] as const;

/**
 * The binding lifecycle's members a caller outside `Package` reaches,
 * through `Package.materialization().binding`. A bind goes through the
 * facade's `bindCompiled`, which tells its bound-data listeners; the
 * lifecycle's own `bindCompiled`, `publish`, `dispose` and the like are
 * `Package`'s alone.
 */
export const BINDING_VIEW_MEMBERS = [
   "bindingState",
   "boundManifestKey",
   "forgetKeyUniqueness",
   "getBuildManifestEntries",
   "getFreshCompilerManifest",
   "hasBoundTableNameManifest",
   "hasUnreadDatabaseTables",
   "holdBindingState",
   "markManifestBindFailed",
   "markServingLive",
   "markStoreBound",
   "readDatabaseColumns",
   "recordManifestBound",
   "releaseBindingState",
   "servedTableIds",
   "snapshot",
   "widenedTables",
] as const;

/**
 * The facade as `Package.materialization()` hands it out: its plan and
 * binding narrowed to {@link PLAN_VIEW_MEMBERS} and
 * {@link BINDING_VIEW_MEMBERS}.
 */
export type PackageMaterializationView = Omit<
   PackageMaterialization,
   "plan" | "binding"
> & {
   readonly plan: Pick<PlanLifecycle, (typeof PLAN_VIEW_MEMBERS)[number]>;
   readonly binding: Pick<
      BindingLifecycle,
      (typeof BINDING_VIEW_MEMBERS)[number]
   >;
};

/** No planned extracts: one list, so a memo over it holds. */
const NO_PLANNED_EXTRACTS: readonly PlannedExtract[] = Object.freeze([]);

export class PackageMaterialization {
   /**
    * The plan, and everything compiled beside it: its derivation, refresh
    * and staleness. `Package` reaches all of it here; a caller outside it,
    * through `Package.materialization()`, only {@link PLAN_VIEW_MEMBERS}.
    * The facade does not forward it.
    */
   readonly plan: PlanLifecycle;
   /** The serve verdicts over the plan and the bindings here. */
   readonly verdicts: ServeVerdicts;
   /** The environment's deployment facts, read live. */
   private deploymentFacts?: DeploymentFacts;
   /**
    * The tables the newest auto-run lists as kept after a rename
    * (Reclaimer.reclaimRenamedTables), set by that run.
    */
   private keptTables: readonly KeptTable[] = [];
   /**
    * What this server's newest refreshes found of each incremental source's
    * checks, by content address, while one is unpassed (see
    * noteIncrementalCheck). In memory, so only a check that could not run is
    * warned of from here (after a restart, the next run that finds it again
    * restores it): a repeated merge key is warned of from the bound
    * manifest's entries, which every replica binds
    * ({@link incrementalCheckWarnings}).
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
   /**
    * For each extract in {@link buildFailures}, the generation bound when its
    * failure was recorded (`0` for none): a bind that later accepts a newer
    * generation of it serves newer data than the failed build, so the
    * failure is forgotten ({@link pruneSupersededExtractFailures}).
    */
   private extractFailureGenerations = new Map<string, number>();
   /**
    * Why this server's last run skipped each table's due refresh, by
    * sourceEntityId: a run that builds a table clears it
    * (skip_unchanged_inputs.ts).
    */
   private skippedRefreshes: Record<string, string> = {};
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

   /**
    * The binding over its life: bind, commit, lapse, retries, holds.
    * `Package` reaches all of it here; a caller outside it, through
    * `Package.materialization()`, only {@link BINDING_VIEW_MEMBERS}. The
    * facade does not forward it.
    */
   readonly binding: BindingLifecycle;
   /** Each indexed dimension's reach (`recordIndexUpstreams`); unset before. */
   private indexEntries: IndexUpstreamsEntry[] | undefined;
   /** Each wire plan with its `indexes`, rendered once. */
   private indexedPlans = new WeakMap<BuildPlan, BuildPlan>();
   /** Told after each bind that changed the data bound ({@link onBoundDataChanged}). */
   private readonly boundDataListeners = new Set<
      (changed: ReadonlySet<string>) => void
   >();

   constructor(private readonly owner: PackageMaterializationOwner) {
      this.plan = new PlanLifecycle(owner, () => this.binding.planChanged());
      this.binding = new BindingLifecycle({
         owner,
         plan: this.plan,
         mode: () => this.snapshotMode(),
         columns: warehouseColumns({
            plan: this.plan,
            connection: (name) => owner.connection(name),
            connectionConfig: (name) =>
               connectionConfigNamed(owner.malloyConfig?.(), name),
         }),
         planInstaller: () => this.deploymentFacts?.planInstaller?.(),
      });
      this.verdicts = new ServeVerdicts({
         plan: this.plan,
         packageName: () => owner.packageName(),
         environmentName: () => owner.environmentName?.(),
         models: () => owner.models(),
         publishedSurface: () => owner.publishedSurface(),
         snapshot: () => this.binding.servedSnapshot(),
         databaseEntries: () => this.binding.servedDatabaseEntries(),
         contractVerdicts: () => this.binding.servedContractVerdicts(),
         deploymentFacts: () => this.deploymentFacts,
         declarationOf: this.binding.declarationLookup,
         persistedViewBuildIDs: () => this.binding.persistedViewBuildIDs(),
         versionTables: () => this.version,
         copiesAsIfBuilt: async () => {
            if (!owner.copiesAsIfBuilt) {
               throw new Error("Nothing says how it would be read.");
            }
            return owner.copiesAsIfBuilt();
         },
      });
   }

   // ---- A version that keeps no model in memory ---------------------------

   /** What its file says of its stored tables. Absent: the models are read. */
   private version: (VersionTables & { bound?: BoundVersion }) | undefined;

   /** Reads the plan, the binding and the models' part in them from `version` from now on. */
   adopt(version: VersionTables & { bound?: BoundVersion; failed?: string }) {
      const { version: last } = this;
      if (last && last.bound === version.bound) return;
      const before = this.binding.boundDataIdentities();
      this.version = version;
      this.plan.adopt(version.bound?.plan ?? null, version.failed);
      this.indexEntries = version.stored?.indexes ?? [];
      this.indexedPlans = new WeakMap();
      this.binding.adopt(version.bound);
      if (version.bound?.status.boundManifestUri) {
         this.clearFailuresOfBoundTables();
      }
      this.tellBoundData(before);
   }

   /** The sources whose table this server's settings refuse, which the version's file does not know. */
   private refusedNow(): ReadonlySet<string> {
      const known = this.version?.stored?.plan.plan?.refusedSources ?? {};
      return new Set(
         Object.entries(this.plan.buildPlan?.refusedSources ?? {}).flatMap(
            ([sourceID, { name, modelPath }]) =>
               sourceID in known ? [] : mkSourceID(name, modelPath ?? ""),
         ),
      );
   }

   private indexFreshnessNow(): IndexFreshnessFact[] {
      const refused = this.refusedNow();
      return (this.version?.stored?.indexFreshness ?? []).map((fact) => ({
         ...fact,
         stored:
            fact.stored &&
            !refused.has(mkSourceID(fact.source, fact.model ?? "")),
      }));
   }

   /** Has the models of `policy` answer from `bound` alone, whatever is bound later. */
   serveBinding(
      policy: PackageModelPolicy,
      { bound, written }: { bound?: BoundVersion; written: WrittenSaves },
   ): void {
      const snapshot = bound
         ? Object.freeze({ ...bound.snapshot, models: written })
         : this.binding.servedSnapshot();
      const rollups = rollupAddressesOf(bound?.plan?.plan ?? null);
      policy.setServingResolvers({
         snapshot: () => snapshot,
         preaggregateEntityIds: () => rollups,
         materializedTables: () => this.verdicts.tableCatalog(),
         reportIncompatible: (handles) => this.binding.onIncompatible(handles),
         versionId: () => this.owner.versionId(),
         inputContract: () => this.owner.inputContract?.(),
      });
   }

   /**
    * Gives a model that has just come to memory what it answers from the tables of
    * `bound` with. `siblingAt`: the model of another file, by the URL that imports it.
    */
   serveModel(
      model: Model,
      facts: ModelFacts,
      { bound, strings }: { bound?: BoundVersion; strings?: AskedStrings },
      siblingAt: (url: string) => ModelDef | undefined,
   ): void {
      model.setServedCopyContext(
         this.owner.packagePath(),
         this.owner.malloyConfig(),
         bound?.plan?.materializePlans ?? {},
         (sourceID) => {
            const at = parseSourceID(sourceID);
            const declaring = at && siblingAt(at.url);
            return declaring && SourceMap.of(declaring).node(sourceID)?.def;
         },
      );
      const modelDef = model.getModelDef();
      if (modelDef && strings) {
         recordStringCapabilities(
            facts,
            stringCapabilitiesFrom(modelDef, strings),
         );
      }
   }

   /**
    * Asks how the sources of `model` compare strings where they reach a table of
    * `snapshot`, a run's own. A bind asks only of the tables that it binds, and a
    * table that this run built first is bound after the run.
    */
   async askStringsFor(model: Model, { entries }: Snapshot): Promise<void> {
      const { stored, bound } = this.version ?? {};
      const facts = model.versionFacts();
      const modelDef = model.getModelDef();
      if (!stored || !facts || !modelDef) return;
      const questions = stringQuestions(
         stored.strings,
         new Set(
            Object.entries(bound?.plan?.plan?.sources ?? {}).flatMap(
               ([sourceID, { sourceEntityId = "" }]) =>
                  sourceEntityId in entries ? sourceID : [],
            ),
         ),
         (connection) => connection,
      );
      const signal = AbortSignal.timeout(STRINGS_TIMEOUT_MS);
      const answers = new Map<string, StringAnswer>();
      const { connections } = this.owner.malloyConfig();
      for (const name of new Set(questions.map((one) => one.connection))) {
         const connection = await connections
            .lookupConnection(name)
            .catch(() => undefined);
         if (!connection) continue;
         const own = questions.filter((one) => one.connection === name);
         for (const one of await askStringsLogged(own, connection, signal)) {
            answers.set(...one);
         }
      }
      const known = await stringCapabilitiesOf(facts);
      const now = stringCapabilitiesFrom(modelDef, { questions, answers });
      recordStringCapabilities(facts, {
         connections: new Map([
            ...(known?.connections ?? []),
            ...now.connections,
         ]),
         sources: new Map([...(known?.sources ?? []), ...now.sources]),
      });
   }

   // ---- The plan (PlanLifecycle) ------------------------------------------

   /**
    * The package's one build plan, as a host reads it (`GET …/build-plan`):
    * every table it plans, stored entries and extracts alike (an extract's
    * entry carries `extract`), and each `#(index)` dimension's upstreams
    * rendered against it. A package that plans nothing answers an empty
    * plan, its indexes listed all the same. While the extracts are still
    * being planned, a BuildPlanRefreshingError (extract_plan_state.ts).
    *
    * Code that must skip extracts says so: with `{ mechanism: "stored" }`,
    * the stored entries alone, the plan as the load derived it before its
    * extracts were planned (the same object while it stands); null when
    * the package declares no stored table or the plan could not be derived.
    * That form never waits on the extract planning, so never throws.
    */
   getBuildPlan(): BuildPlan;
   getBuildPlan(only: StoredEntriesOnly): BuildPlan | null;
   getBuildPlan(only?: StoredEntriesOnly): BuildPlan | null {
      if (only?.mechanism === "stored") return this.plan.buildPlan;
      return this.withIndexUpstreams(
         this.plan.servedBuildPlan(this.plan.buildPlan ?? EMPTY_SERVED_PLAN),
      );
   }

   /**
    * Record each fingerprinted `#(index)` dimension's reach against the plan
    * now in force (`plan/index_upstreams.ts`), by sourceID, so a re-derived
    * plan renders its own addresses. Returns the cause of each entry the
    * plan in force lists as `null`. Never throws: a reach that cannot be
    * computed is unknown.
    *
    * `computed` is the load worker's reach of each indexed source, used when
    * it was computed against what is in force here (`workerRootReaches`);
    * any source it lacks is walked here, one per task, and logs how many
    * were.
    */
   async recordIndexUpstreams(
      dimensions: readonly IndexedDimension[],
      computed?: WorkerIndexReach,
   ): Promise<IndexUpstreamsUnknown[]> {
      const models = this.owner.models();
      const inputs = {
         modelDefOf: (modelPath: string) =>
            models.get(modelPath)?.getModelDef(),
         plan: this.plan.buildPlan,
         compilerKeys: this.plan.compilerKeys,
         connectionDigests: this.plan.connectionDigests,
         declaredSource: (sourceID: string) => this.declaredSource(sourceID),
         storesNothing: this.plan.storesNothing(),
      };
      try {
         const fromWorker = workerRootReaches(computed, inputs);
         if (dimensions.length > 0) {
            const roots = new Set(
               dimensions.map((d) => rootReachKey(d.modelPath, d.sourceName)),
            );
            logger.info("Package index reaches recorded", {
               packageName: this.owner.packageName(),
               indexedSources: roots.size,
               // Sources the worker's reach did not cover, walked on this thread.
               walkedOnMainThread: [...roots].filter((k) => !fromWorker?.has(k))
                  .length,
            });
         }
         this.indexEntries = await indexReachesYielding(
            dimensions,
            inputs,
            fromWorker,
         );
      } catch (err) {
         logger.warn(
            "Package index reaches could not be recorded; each reads unknown",
            {
               packageName: this.owner.packageName(),
               code: errorCodeOf(err),
            },
         );
         this.indexEntries = dimensions.map(
            ({ recorded: _, ...dimension }) => ({
               dimension,
               reach: { unknown: "threw" },
            }),
         );
      }
      this.indexedPlans = new WeakMap();
      return this.renderIndexes(this.servedOrPersistPlan()).unknown;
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
    * The plan as served, its extracts joined; the persist plan alone while
    * the extract plan is still being made.
    */
   private servedOrPersistPlan(): BuildPlan {
      const persist = this.plan.buildPlan ?? EMPTY_PLAN;
      try {
         return this.plan.servedBuildPlan(persist);
      } catch (err) {
         // Still being made: expected, and read again once it is. Anything
         // else is a fault the persist-only plan would otherwise hide.
         if (!(err instanceof BuildPlanRefreshingError)) {
            const versionId = this.owner.versionId();
            const name = err instanceof Error ? err.name : typeof err;
            // Masked as every other log line's text is.
            const masked = redactSecrets(
               err instanceof Error ? err.message : String(err),
               "operator",
            );
            logger.warn(
               "The served build plan could not be read; indexes are read against the persist plan alone",
               {
                  packageName: this.owner.packageName(),
                  ...(versionId ? { versionId } : {}),
                  name,
                  code: errorCodeOf(err),
                  message: masked,
               },
            );
         }
         return persist;
      }
   }

   /** See `declaredSourceIn` (plan/index_upstreams.ts). */
   private declaredSource(
      sourceID: string,
   ): { struct: object; modelDef: ModelDef } | undefined {
      return declaredSourceIn(this.owner.packagePath(), sourceID, (modelPath) =>
         this.owner.models().get(modelPath)?.getModelDef(),
      );
   }

   private renderIndexes(plan: BuildPlan): ReturnType<typeof renderIndexes> {
      return renderIndexes(this.indexEntries ?? [], plan, {
         resolvedConnections: new Set(Object.keys(this.plan.connectionDigests)),
         rollupBases: this.plan.rollupBases,
      });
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
      const plan = this.plan.servingPlan();
      const refused = plan?.refusedSources ?? {};
      // A source left out because its upstream check could not finish
      // (`upstream_check_incomplete`) is one too: a run that plans it read
      // what this plan could not.
      const incomplete = (plan?.omittedSources ?? [])
         .filter((o) => o.reason === UPSTREAM_CHECK_INCOMPLETE)
         .map((o) => o.sourceID);
      return [
         ...new Set([
            ...Object.entries(refused)
               .filter(([, refusal]) => REREAD_REFUSALS.has(refusal.reason))
               .map(([sourceID]) => sourceID),
            ...incomplete,
         ]),
      ]
         .filter((sourceID) => planned.has(sourceID))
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

   // ---- Bindings and the snapshot -----------------------------------------

   /** Whether an extract generation is bound. */
   hasBoundExtractEntries(): boolean {
      return this.binding.boundExtractEntries().length > 0;
   }

   /** Point every model's policy at this package's snapshot; idempotent. */
   wireServingResolvers(
      policy: PackageModelPolicy = this.owner.modelPolicy(),
   ): void {
      policy.setServingResolvers({
         snapshot: () => this.binding.servedSnapshot(),
         preaggregateEntityIds: () => this.getPreaggregateEntityIds(),
         materializedTables: () => this.verdicts.tableCatalog(),
         reportIncompatible: (handles) => this.binding.onIncompatible(handles),
         versionId: () => this.owner.versionId(),
         inputContract: () => this.owner.inputContract?.(),
      });
   }

   /**
    * What the package binds now, read live ({@link BoundTables}): what
    * `Package` and, through it, a run read of the bound tables.
    */
   boundTables(): BoundTables {
      return this.binding;
   }

   /**
    * The snapshot a bind of a run's database `entries` would make, without
    * binding them ({@link BindingLifecycle.snapshotOver}): what a build
    * over this run's stored tables routes its query through.
    */
   async snapshotOver(
      entries: Record<string, ManifestEntry>,
      /** Of a held version, whose models over the tables are saved. */
      overBuilt?: (tables: FreshnessManifest) => Promise<Snapshot | undefined>,
   ): Promise<Snapshot> {
      const { tableNameManifest } = splitManifestEntries(
         entries,
         "a run's entries",
         { quiet: true },
      );
      return (
         (await overBuilt?.(tableNameManifest)) ??
         this.binding.snapshotOver(tableNameManifest)
      );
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
      const ids = rollupAddressesOf(plan);
      this.preaggregateEntityIdCache = { plan, ids };
      return ids;
   }

   /**
    * Record that `uri`'s manifest is bound. Asserted rather than derived from
    * the entry count (a bind may carry no database entries); called after both
    * tiers apply.
    */
   markManifestBound(
      uri: string,
      digest?: string,
      held?: ReadonlyMap<string, string>,
   ): void {
      this.binding.markManifestBound(uri, digest, held);
      this.clearFailuresOfBoundTables();
   }

   /**
    * Forget the recorded build failure of each address a host's manifest
    * just bound a table for: that table is newer than the failed build.
    */
   private clearFailuresOfBoundTables(): void {
      this.noteRunOutcome(this.binding.boundAddresses(), {});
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
    * reads ({@link BindingLifecycle.readDatabaseColumns}) answer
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
      this.binding.markServingLive();
   }

   /** Record that a host owns this version's binding ({@link hostOwned}). */
   markHostOwned(): void {
      this.hostOwned = true;
   }

   /** Whether a host owns this version's binding ({@link hostOwned}). */
   isHostOwned(): boolean {
      return this.hostOwned;
   }

   /**
    * See {@link BindingLifecycle.bindCompiled}. Once it commits, each
    * {@link onBoundDataChanged} listener is told of new data.
    */
   async bindCompiled(update: BindUpdate): Promise<void> {
      const before = this.binding.boundDataIdentities();
      await this.binding.bindCompiled(update);
      this.tellBoundData(before);
   }

   /** Tells the {@link onBoundDataChanged} listeners what is bound otherwise than `before`. */
   private tellBoundData(before: ReadonlyMap<string, string>): void {
      if (this.boundDataListeners.size === 0) return;
      const after = this.binding.boundDataIdentities();
      const changed = new Set<string>();
      for (const [address, identity] of after) {
         if (before.get(address) !== identity) changed.add(address);
      }
      for (const address of before.keys()) {
         if (!after.has(address)) changed.add(address);
      }
      if (changed.size === 0) return;
      for (const listener of this.boundDataListeners) {
         try {
            // What a listener starts outlives this bind, and reads the
            // generations bound when it runs, never a query's pin.
            outsideQueryPin(() => listener(changed));
         } catch (error) {
            logger.warn("A bound-data listener failed", {
               packageName: this.owner.packageName(),
               code: errorCodeOf(error),
            });
         }
      }
   }

   /**
    * Call `listener` after each bind that commits new data, with the content
    * addresses whose bound table, generation or `dataAsOf` it changed: what
    * an `#(index)` dimension's values may have changed with. Returns the
    * unsubscribe.
    */
   onBoundDataChanged(
      listener: (changed: ReadonlySet<string>) => void,
   ): () => void {
      this.boundDataListeners.add(listener);
      return () => this.boundDataListeners.delete(listener);
   }

   /**
    * Which bound data an `#(index)` dimension's values are read from now
    * (`indexedDataIdentity`): changes exactly when a bind serves new data on
    * its reach. Read just before the values are.
    */
   indexedDataIdentity(field: IndexedField): string {
      return indexedDataIdentity(
         this.servedIndexes(),
         this.binding.boundDataIdentities(),
         field,
      );
   }

   /**
    * Whether new data bound for `changed` reaches any of `fields`, by the
    * rule {@link indexedDataIdentity} keys their values on.
    */
   boundDataReachesIndex(
      changed: ReadonlySet<string>,
      fields: readonly IndexedField[],
   ): boolean {
      return fieldsReadAny(this.servedIndexes(), fields, changed);
   }

   /** The served plan's `indexes`; undefined while it cannot be read. */
   private servedIndexes(): BuildPlan["indexes"] | undefined {
      try {
         return this.getBuildPlan().indexes;
      } catch {
         return undefined;
      }
   }

   /**
    * Give the package the environment's deployment facts its publish warnings
    * read, read live on every package read, so a connection edited after the
    * load changes its warning with no reload.
    */
   setDeploymentFacts(facts: DeploymentFacts): void {
      this.deploymentFacts = facts;
   }

   // ---- Verdicts (ServeVerdicts) ------------------------------------------

   /**
    * One verdict per table of every kind: each stored table's
    * ({@link ServeVerdicts.verdicts}) and each `#(extract)`'s its load did
    * not refuse ({@link withExtractVerdicts}), the same rows a dry run's
    * preview judges.
    */
   serveVerdicts(): ServeVerdict[] {
      return this.withExtractVerdicts(
         this.withFreshnessStatus(this.withAsOfBuild(this.verdicts.verdicts())),
         this.plannedExtracts(),
      );
   }

   /**
    * Each planned table's verdict with its freshness status
    * (freshness_status.ts): its window and where it came from, its state
    * while bound, when it is next due, and why its last refresh was skipped.
    */
   private withFreshnessStatus(verdicts: ServeVerdict[]): ServeVerdict[] {
      // Status only adds to the verdicts: a plan or binding that cannot be
      // read leaves them as they are.
      let sources: NonNullable<BuildPlan["sources"]>;
      let bound: FreshnessManifest;
      let materialization: ApiPackage["materialization"];
      let declared: ReturnType<typeof servedFreshnessIndex>;
      let facts: FreshnessFacts;
      try {
         sources = this.plan.buildPlan?.sources ?? {};
         bound = this.binding.boundDatabaseEntries() ?? {};
         materialization = this.owner.metadata?.().materialization;
         // A bound entry carries only its `dataAsOf`: held to the
         // declarations serving holds it to (binding_lifecycle.ts).
         declared = servedFreshnessIndex(
            this.plan.servingPlan(),
            this.simulated,
         );
         facts = this.plan.freshnessFacts;
      } catch {
         return verdicts;
      }
      const schedule = this.armedSchedule(materialization?.schedule);
      const now = new Date();
      return verdicts.map((verdict) => {
         const source = sources[verdict.sourceID];
         if (!source) return verdict;
         const entry = bound[source.sourceEntityId];
         // Where the planner resolved the window from: the table's own
         // declaration, or the stored base a rollup follows.
         const follows = facts.follows[verdict.sourceID];
         const ownWindow =
            facts.declared[verdict.sourceID]?.window ??
            (follows ? facts.declared[follows]?.window : undefined);
         const status = tableFreshnessStatus({
            window: source.freshness?.window,
            ownWindow,
            packageWindow: materialization?.freshness?.window,
            schedule,
            simulated: this.simulated,
            bound: entry
               ? withDeclaredFreshness(
                    entry,
                    declared.factsAt(source.sourceEntityId),
                 )
               : undefined,
            skipReason: this.skippedRefreshes[source.sourceEntityId],
            now,
         });
         return { ...verdict, ...status };
      });
   }

   // ---- The materialization summary ---------------------------------------

   /**
    * The package schedule when this server's scheduler arms it, else
    * undefined: the scheduler is off, or {@link scheduleDisarmedReason}
    * names why it is not armed.
    */
   private armedSchedule(
      schedule: string | null | undefined,
   ): string | undefined {
      if (!schedule || getMaterializationSchedulerConfig() === null) {
         return undefined;
      }
      try {
         // Until the version rows are read, which version is `latest` is
         // not known, so no package-scoped due time is claimed.
         return this.disarmedReason() === undefined ? schedule : undefined;
      } catch {
         return undefined;
      }
   }

   /**
    * Why a scheduler would not arm this package's declared schedule, read
    * from the package alone; undefined when it would. `host_owned`: a host
    * owns the binding (a manifest location, or one bound before).
    * `invalid_policy`: the persistence policy disarms it (a schedule beside
    * a window). `not_latest`: a published version that is not its package's
    * `latest`, under a package-scoped schedule, which arms only for
    * `latest`; a version-scoped one arms on every version
    * (schedule_eligibility.ts, as the scheduler reads it). Until the
    * version rows are read, which version is `latest` is not known: no
    * reason is given, and the scheduler's own sweep answers. Throws when
    * the package's metadata cannot be read.
    */
   scheduleDisarmedReason():
      | "host_owned"
      | "invalid_policy"
      | "not_latest"
      | undefined {
      const reason = this.disarmedReason();
      return reason === "latest_unknown" ? undefined : reason;
   }

   /** {@link scheduleDisarmedReason}, with an unread `latest` named. */
   private disarmedReason():
      | "host_owned"
      | "invalid_policy"
      | "not_latest"
      | "latest_unknown"
      | undefined {
      if (this.hostOwned) return "host_owned";
      const metadata = this.owner.metadata();
      if (metadata.manifestLocation) return "host_owned";
      if (this.persistencePolicyWarnings().length > 0) return "invalid_policy";
      const versionId = this.owner.versionId();
      if (versionId === undefined) return undefined;
      const scope = scopeOf(metadata.scope, metadata.materialization);
      if (scope === null) return "invalid_policy";
      if (scope === "version") return undefined;
      const packageName = this.owner.packageName();
      const versions = this.deploymentFacts?.versionsOf?.(packageName);
      if (versions === undefined) return "latest_unknown";
      const latest = scheduledVersions(
         versions.filter((v) => !v.archived),
         (name) => this.deploymentFacts?.latestOf?.(name),
      ).get(packageName)?.versionId;
      return latest === versionId ? undefined : "not_latest";
   }

   /** The addresses built since this copy loaded: a target warning on one is over. */
   private readonly builtSinceLoad = new Set<string>();

   /**
    * Record a run's outcome for the summary: the addresses it built clear
    * any failure or skip recorded for them, and its failures and skips are
    * recorded.
    */
   noteRunOutcome(
      built: Iterable<string>,
      failures: Readonly<Record<string, { reason: string }>>,
      skipped: Readonly<Record<string, string>> = {},
   ): void {
      const next = { ...this.buildFailures };
      const skips = { ...this.skippedRefreshes, ...skipped };
      for (const sourceEntityId of built) {
         this.builtSinceLoad.add(sourceEntityId);
         delete next[sourceEntityId];
         delete skips[sourceEntityId];
         this.extractFailureGenerations.delete(sourceEntityId);
      }
      const extracts = Object.keys(failures).length
         ? this.plannedExtracts()
         : [];
      for (const [sourceEntityId, failure] of Object.entries(failures)) {
         next[sourceEntityId] = { reason: failure.reason };
         // A table this run tried to build was not skipped.
         delete skips[sourceEntityId];
         const extract = extracts.find(
            (p) => p.sourceEntityId === sourceEntityId,
         );
         if (extract) {
            this.extractFailureGenerations.set(
               sourceEntityId,
               this.boundExtractGeneration(extract),
            );
         }
      }
      this.buildFailures = next;
      this.skippedRefreshes = skips;
   }

   /**
    * Forget each extract failure a bind has since superseded: a generation
    * of that extract is bound now that its readers accept, and it is newer
    * than the one bound when the build failed. A host's manifest bind, or
    * another replica's build bound at reload, serves newer data than the
    * failed build, which only a local build of it cleared before. A bind
    * back to an older generation, or a manifest its readers refuse as a
    * whole, keeps the failure.
    */
   private pruneSupersededExtractFailures(): void {
      if (this.extractFailureGenerations.size === 0) return;
      const extracts = this.plannedExtracts();
      let next: Record<string, { reason: string }> | undefined;
      for (const [id, atFailure] of this.extractFailureGenerations) {
         const extract = extracts.find((p) => p.sourceEntityId === id);
         if (!extract) continue;
         if (this.boundExtractGeneration(extract) <= atFailure) continue;
         next ??= { ...this.buildFailures };
         delete next[id];
         this.extractFailureGenerations.delete(id);
      }
      if (next) this.buildFailures = next;
   }

   /**
    * The generation of `extract` bound now that its readers accept (`0` for
    * none). Its readers judge the whole entry set (an older-address entry
    * beside a newer generation of one target is ambiguous, and read as
    * neither), so the set is checked first and the generation read from the
    * entry they accept.
    */
   private boundExtractGeneration(extract: PlannedExtract): number {
      const accepts = this.owner.extractGenerationBound;
      if (!accepts) return 0;
      const entries = this.binding.boundExtractEntries();
      if (!accepts.call(this.owner, entries, extract)) return 0;
      let generation = 0;
      for (const entry of entries) {
         const g = entryGeneration(entry);
         if (
            typeof g === "number" &&
            g > generation &&
            accepts.call(this.owner, [entry], extract)
         ) {
            generation = g;
         }
      }
      return generation;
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
      const extracts = draft === undefined ? this.plannedExtracts() : [];
      this.pruneSupersededExtractFailures();
      const summary = materializationSummary({
         plan: draft ?? {
            plan: this.plan.buildPlan,
            persistedViews: this.plan.persistedViews,
            refusedRollups: this.plan.refusedRollups,
         },
         mode: this.materializationMode(),
         ...(draft === undefined && {
            verdicts: this.withExtractVerdicts(
               verdicts ?? this.serveVerdicts(),
               extracts,
            ),
         }),
         ...(extracts.length > 0 && {
            extracts: {
               planned: extracts,
               bound: this.boundExtracts(extracts),
            },
         }),
         bound: { database: this.binding.boundDatabaseEntries() ?? {} },
         failures: this.buildFailures,
         notFound: new Set(this.version?.bound?.outcome.notFound),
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
         // A view's, a rollup's or a view extract's root is its source.
         const root =
            item.kind === "view" || item.kind === "rollup"
               ? item.source
               : item.kind === "extract"
                 ? (item.source ?? item.name)
                 : item.name;
         return (
            root !== undefined &&
            item.modelPath !== undefined &&
            exported.has(mkSourceID(root, item.modelPath))
         );
      };
   }

   /**
    * Each name the published surface exports, as `name@file` with the name
    * and file that declare it, read from the source's `sourceID`: a hidden
    * source that shares an exported source's name in another file is not on
    * the surface, and an export renamed on import (`orders is
    * internal_orders`) is keyed by the source it declares.
    */
   declaredOnSurface(): string[] {
      const surface = this.owner.publishedSurface();
      return surface ? [...this.exportedDeclarations(surface)].sort() : [];
   }

   private exportedDeclarations(
      surface: { modelPath: string; names: string[]; queries?: string[] }[],
   ): Set<string> {
      if (this.version) return new Set(this.version.declaredOnSurface);
      const root = this.owner.packagePath();
      const models = this.owner.models();
      const exported = new Set<string>();
      for (const { modelPath, names, queries } of surface) {
         const contents = models.get(modelPath)?.getModelDef()?.contents;
         for (const name of [...names, ...(queries ?? [])]) {
            const def = contents?.[name] as
               | { sourceID?: string; location?: { url?: string } }
               | undefined;
            const declared = parseSourceID(def?.sourceID);
            const url = declared?.url ?? def?.location?.url;
            let file = modelPath;
            if (url?.startsWith("file:")) {
               try {
                  file = path
                     .relative(root, diskFile(root, url))
                     .split(path.sep)
                     .join("/");
               } catch {
                  // Not a file this package holds: named by its model.
               }
            }
            exported.add(mkSourceID(declared?.name ?? name, file));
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
      this.pruneSupersededExtractFailures();
      const key = [
         this.plan.buildPlan,
         this.binding.snapshot(),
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

   /**
    * See {@link ServeVerdicts.preview}; with a verdict for each `#(extract)`
    * not refused at load ({@link extractVerdicts}).
    */
   async previewServeVerdicts(): Promise<ServeVerdict[]> {
      return this.withExtractVerdicts(
         this.withAsOfBuild(await this.verdicts.preview()),
         this.plannedExtracts(),
      );
   }

   /** The package's planned extracts; none while that plan is being made. */
   private plannedExtracts(): readonly PlannedExtract[] {
      try {
         return this.plan.extractPlan;
      } catch {
         // One empty list, so a memo over it holds while the plan is made.
         return NO_PLANNED_EXTRACTS;
      }
   }

   /**
    * Which of `extracts` have a generation bound now that their readers
    * accept (the read path's own check, `generationOf`), by
    * `extractBoundKey`: an entry it rejects, such as one with no snapshot,
    * is not bound.
    */
   private boundExtracts(extracts: readonly PlannedExtract[]): Set<string> {
      const entries = this.binding.boundExtractEntries();
      const out = new Set<string>();
      const accepts = this.owner.extractGenerationBound;
      if (entries.length === 0 || !accepts) return out;
      for (const p of extracts) {
         if (accepts.call(this.owner, entries, p)) {
            out.add(extractBoundKey(p.target, p.address));
         }
      }
      return out;
   }

   /**
    * `verdicts` with one for each of `extracts` it lacks and its load did
    * not refuse: `serves` while a generation of it is bound, else
    * `awaiting_build`. An extract is never answered live, so it has no
    * `live` verdict; a refused one has none (its summary row says why).
    */
   private withExtractVerdicts(
      verdicts: ServeVerdict[],
      extracts: readonly PlannedExtract[],
   ): ServeVerdict[] {
      if (extracts.length === 0) return verdicts;
      const judged = new Set(verdicts.map((v) => v.sourceID));
      const bound = this.boundExtracts(extracts);
      const { manifestUnread } = this.binding.snapshot();
      const added: ServeVerdict[] = [];
      for (const p of extracts) {
         if (p.refusal || judged.has(p.sourceID)) continue;
         const serves = bound.has(extractBoundKey(p.target, p.address));
         added.push({
            sourceName: p.queryName,
            sourceID: p.sourceID,
            modelPath: p.modelPath,
            origin: "extract",
            tier: "extract",
            verdict: serves ? "serves" : "awaiting_build",
            ...(!serves && manifestUnread
               ? manifestUnreadWhy(`The copy ${p.target}`, true)
               : {
                    message: serves
                       ? `A generation of ${p.target} is bound: queries on it read that copy, never its origin.`
                       : `No generation of ${p.target} serves yet: queries on it fail 409 SOURCE_REFUSED (load-table-unbuilt; load-table-expired past its bound) until a build binds one, and are never answered live.`,
                 }),
         });
      }
      return added.length > 0 ? [...verdicts, ...added] : verdicts;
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
         ...this.nativeSchemaWarnings(),
         ...this.binding.databaseTableUnreadWarnings(),
         ...this.servedCopyWarnings(),
         ...this.gateJoinFreshnessWarnings(),
         ...this.repeatedJoinOneKeyWarnings(),
         ...this.lateRowWarnings(),
         ...this.simulationManifestWarnings(),
         ...this.contentManifestWarnings(),
         ...this.incrementalCheckWarnings(),
         ...this.unprovenGenerationWarnings(),
         ...this.keptTableWarnings(),
         ...this.annotationFindingWarnings(),
         ...nearMisses,
         ...this.persistRefusalWarnings(),
         ...this.asOfBuildWarnings(),
         ...this.extractRefusalWarnings(),
         // One verdict pass: unreachable, and the deployment facts.
         ...this.verdictWarnings(),
      ];
   }

   annotationFindingWarnings(): ApiPackageWarning[] {
      const sources = this.plan.buildPlan?.sources ?? {};
      const findings = [
         ...this.plan.annotationFindings,
         ...this.containerFindings(),
      ];
      return warnings.annotationFindingWarnings(
         findings.filter(({ plannedSourceID }) => {
            const address = plannedSourceID
               ? sources[plannedSourceID]?.sourceEntityId
               : undefined;
            return !address || !this.builtSinceLoad.has(address);
         }),
         this.extractPlanSoFar(),
         sources,
      );
   }

   private containersRead: TargetContainerReadings | undefined;

   /**
    * Asks, by `read`, whether the schemas and datasets that the version's tables are
    * placed in are there, for the warnings of {@link annotationFindingWarnings}.
    */
   async readContainers(
      read: (containers: TargetContainer[]) => Promise<TargetContainerReadings>,
   ): Promise<void> {
      const { stored } = this.version ?? {};
      const containers = stored ? containersToRead(stored) : [];
      if (containers.length > 0) this.containersRead = await read(containers);
   }

   private containerFindings() {
      const { stored, bound } = this.version ?? {};
      return this.containersRead && stored && bound?.plan
         ? containerWarnings(bound.plan, stored, this.containersRead)
         : [];
   }

   /** The extract plan, or none while it is still being made. */
   private extractPlanSoFar(): readonly PlannedExtract[] {
      try {
         return this.plan.extractPlan;
      } catch {
         return [];
      }
   }

   /**
    * One `extract-refused` warning per planned extract refused at load;
    * none while the extract plan is still being made (it is the plan's to
    * say, once made).
    */
   private extractRefusalWarnings(): ApiPackageWarning[] {
      const extracts = this.extractPlanSoFar();
      // A refusal can quote the warehouse's error, which can name a place
      // the server keeps files: shown package-relative, as every caller
      // surface shows it.
      const packagePath = this.owner.packagePath();
      return warnings.extractRefusalWarnings(extracts).map((w) => ({
         ...w,
         message: callerVisibleText(w.message, packagePath),
      }));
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
         warnings.incrementalCheckStates(
            this.incrementalChecks,
            this.binding.boundMergeKeysNotUnique(),
         ),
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

   /** See package_warnings.ts, `contentManifestWarnings`. */
   private contentManifestWarnings(): ApiPackageWarning[] {
      const named = this.owner.metadata().manifestLocation;
      return warnings.contentManifestWarnings(
         Boolean(named) &&
            readableManifestLocation(this.owner.versionId(), named) === null,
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
         {
            persistedViews: this.plan.persistedViews,
            persistedQueries: this.plan.persistedQueries,
         },
         only,
         this.plan.neverLiveUnknown,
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
      if (this.version) {
         const refused = this.refusedNow();
         return (this.version.stored?.warnings ?? []).filter(
            ({ model = "", subject = "" }) =>
               !refused.has(mkSourceID(subject, model)),
         );
      }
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
      return warnings.servedCopyWarnings(
         this.version
            ? this.version.copies.map(
                 ({ modelPath, report }) =>
                    [modelPath, report?.problems ?? []] as const,
              )
            : Array.from(
                 this.owner.models(),
                 ([modelPath, model]) =>
                    [modelPath, model.servedCopyProblems() ?? []] as const,
              ),
      );
   }

   private nativeSchemaWarnings(): ApiPackageWarning[] {
      if (this.version) {
         return warnings.nativeSchemaWarnings(
            this.version.copies.map(
               ({ modelPath, report }) =>
                  [modelPath, report?.nativeTypes ?? []] as const,
            ),
         );
      }
      const { bindings } = this.binding.snapshot();
      return warnings.nativeSchemaWarnings(
         Array.from(this.owner.models(), ([modelPath, model]) => {
            const modelDef = model.getModelDef();
            return [
               modelPath,
               modelDef
                  ? nativeSchemaNotices(
                       bindings,
                       modelDef,
                       this.plan.materializePlans,
                    )
                  : [],
            ] as const;
         }),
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

   /**
    * The freshness checks' findings (plan/freshness_checks.ts) over the
    * plan in force, its facts, the package's `materialization` and its
    * models' `#(index)` dimensions that only warn: a structural chain link.
    * Every other one fails the load ({@link loadGateText}), so one here was
    * found after the gate, and is a warning too.
    */
   freshnessCheckWarnings(): ApiPackageWarning[] {
      return warnings.freshnessCheckWarnings(this.freshnessCheckFindings(), {
         servedLate: true,
      });
   }

   /**
    * The findings behind {@link freshnessCheckWarnings} and the load gate,
    * each with whether it fails the load (a structural chain link never
    * does). None while the plan is failed: a package whose plan
    * fails is not checked. Over the stored entries and the planned
    * extracts: the plan the memo holds changes when either does.
    */
   freshnessCheckFindings(): FreshnessCheckFinding[] {
      if (this.plan.failed) return [];
      const stored = this.plan.buildPlan;
      // The checks read the extracts' entries too (check 9 holds an
      // extract's freshness.max to the schedule as a stored table's), once
      // they are planned; until then the stored entries alone.
      const extracts = this.plannedExtracts();
      const plan =
         extracts.length > 0
            ? this.plan.servedBuildPlan(stored ?? EMPTY_SERVED_PLAN)
            : stored;
      const facts = this.plan.freshnessFacts;
      const { version } = this;
      const models = version ? undefined : this.owner.models();
      const materialization = this.owner.metadata().materialization;
      // Once per plan generation: a package read lists its warnings, and
      // the checks walk every model's index notes and a schedule's gaps.
      const memo = this.freshnessFindingsMemo;
      const config = JSON.stringify(materialization ?? null);
      if (
         memo &&
         memo.plan === plan &&
         memo.extracts === extracts &&
         memo.facts === facts &&
         memo.models === models &&
         memo.config === config
      ) {
         return memo.findings;
      }
      const findings = freshnessGateFindings(
         { plan, freshnessFacts: facts },
         materialization,
         models
            ? indexFreshnessFactsOf(models, stored, facts)
            : this.indexFreshnessNow(),
         warnings.scheduleGapSeconds,
         // The metadata may be a PATCH's, newer than the policy the plan
         // was derived under: judge the policy in the metadata, the
         // extracts' own freshness.max included, which the extract scan
         // judged under publisher.json.
         true,
         extracts,
      );
      this.freshnessFindingsMemo = {
         plan,
         extracts,
         facts,
         models,
         config,
         findings,
      };
      return findings;
   }

   /**
    * The enforceable freshness findings, one coded line each, or "" when
    * there is none: the freshness part of {@link loadGateText}, which a
    * PATCH that edits the policy is judged by.
    */
   formatFreshnessGateText(): string {
      return freshnessGateLines(this.freshnessCheckFindings()).join("\n");
   }

   /** {@link freshnessCheckFindings}' last answer, and what it was over. */
   private freshnessFindingsMemo:
      | {
           plan: unknown;
           extracts: unknown;
           facts: unknown;
           models: unknown;
           config: string;
           findings: FreshnessCheckFinding[];
        }
      | undefined;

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
    * re-derivation and a package compile read off the plan they derive;
    * then each enforceable freshness finding ({@link freshnessCheckFindings}),
    * which reads the package's `materialization` too, as a package compile
    * does (`loadVerdictOfPlan`).
    */
   loadGateText(nameProblems: readonly PersistNameProblem[]): string {
      const plan = loadGateText(
         {
            plan: this.plan.buildPlan,
            annotationFindings: this.plan.annotationFindings,
            incrementalDeclarations: this.plan.incrementalDeclarations,
            materializePlans: this.plan.materializePlans,
            persistedViews: this.plan.persistedViews,
            persistedQueries: this.plan.persistedQueries,
            modelGateLines: {
               nearMiss: this.nearMissLines(),
               nameProblems: [...nameProblems],
            },
         },
         {
            versionScoped: this.plan.versionOwnsTables(),
         },
      );
      return [plan, ...freshnessGateLines(this.freshnessCheckFindings())]
         .filter(Boolean)
         .join("\n");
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
         {
            persistedViews: this.plan.persistedViews,
            persistedQueries: this.plan.persistedQueries,
         },
      );
   }
}

/** The addresses of the tables that pre-aggregation made. */
function rollupAddressesOf(plan: BuildPlan | null): ReadonlySet<string> {
   return new Set(
      Object.values(plan?.sources ?? {}).flatMap(
         ({ origin, sourceEntityId }) =>
            isRollupOrigin(origin) && sourceEntityId ? sourceEntityId : [],
      ),
   );
}
