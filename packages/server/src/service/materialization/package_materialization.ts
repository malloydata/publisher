// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package facade: one package version's materialization, composing
 * plan/, run/ and serve/ for `Package` and `Environment`, and the module's
 * one door for them. It holds the version's bindings, its snapshot and
 * whether a host owns it, and delegates the rest to three collaborators:
 *
 * | Concern | Held by |
 * | --- | --- |
 * | The plan: load, stale, refresh, when current | {@link PlanLifecycle} (`plan_lifecycle.ts`) |
 * | Serve verdicts, the preview, the path report's catalog | {@link ServeVerdicts} (`serve_verdicts.ts`) |
 * | Package warnings and publish rejections | `package_warnings.ts` |
 * | Bind a manifest, swap the snapshot, push it to the models | this facade |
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
 * Effects: logs, and the bind metrics.
 */

import {
   type ColumnContract,
   compatible,
   contractWithoutPassedKeys,
   type KeyedSource,
   keyUniquenessOfContract,
   parseContract,
} from "./domain/column_contract";
import { splitManifestEntries } from "./run/manifest_loader";
import type { SimulatedBuild } from "./simulated_build";
import { packageRelativeSourceID } from "./text/read_text";
import {
   CapabilityReadRound,
   type CapabilityUnread,
   refreshStringCapabilities,
   stringCapabilitiesOf,
} from "./serve/source_capability";
import {
   capabilityFingerprint,
   type UpstreamStringCapability,
} from "./domain/string_reads";
import { stringCapabilityKeyParts } from "./domain/compiled_build_plan";
import type { Collation } from "./domain/collation";
import * as path from "path";
import { fileURLToPath } from "url";
import { stopsReadAt } from "./domain/freshness";
import {
   type TargetContainer,
   targetContainerKey,
} from "./domain/target_containers";
import { recordScopeFacts } from "./serve/scope_facts";
import type { Connection, MalloyConfig } from "@malloydata/malloy";
import { components } from "../../api";
import type { ChainBuildRequest, ChainBuildText } from "./domain/chain_build";
import { logger } from "../../logger";
import { callerVisibleText } from "../../package_relative_text";
import {
   recordBindRenamedEntries,
   recordIncompatibleDetected,
   recordReadRetry,
   recordRebind,
   recordTableReads,
   type BuildTier,
   type TableReadTrigger,
   recordSourceBound,
   recordSourceDeclined,
   recordStoredColumnTypeMismatch,
} from "../../materialization_metrics";
import { errorCodeOf } from "../../error_code";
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
import {
   type Binding,
   type BindingKind,
   makeSnapshot,
   pin,
   type Snapshot,
   underCompilerKeys,
   withEntryKeyChecks,
} from "./domain/binding";
import {
   observedDatabaseColumns,
   readTableCollations,
   readTableColumns,
   withCollations,
} from "./run/database_column_read";
import { storageTablePath } from "./domain/storage_table_path";
import {
   readStoredEntries,
   type StoredTableSite,
} from "./run/stored_table_read";
import {
   applyObservedColumns,
   type DriftDeclaration,
   bindDatabaseEntries,
   bindStorageEntries,
   deriveDatabaseServeBindings,
   holdStorageToContracts,
   type IncompatibleTable,
   type UnreadTable,
   kindFromPlan,
   persistStoredColumnsOf,
} from "./serve/bind";
import {
   type ContractVerdict,
   type ServeVerdict,
   type ViewServeVerdict,
} from "./serve/serve_verdict";
import {
   type BoundTableTypeFinding,
   boundTableTypeFindings,
} from "./serve/storage_bindings";
import { STORED_COLUMN_TYPE_MISMATCH_CODE } from "./stored_column_types";
import { tablePathParts } from "../quoting";
import * as warnings from "./package_warnings";
import type { IncrementalCheckState } from "./package_warnings";
import type { IncrementalCheckFinding } from "./domain/incremental";
import { PlanLifecycle } from "./plan_lifecycle";
import { type DeploymentFacts, ServeVerdicts } from "./serve_verdicts";
import { SourceMap } from "./text/source_map";
import { gateJoinFreshnessWarnings } from "./plan/gate_join_freshness";
import type { KeptTable } from "./domain/types";
import type { LateRows } from "./domain/types";
import type { LedgerParent } from "./run/incremental_apply";
import {
   boundParentReads,
   incrementalEntriesOf,
   type UnprovenGeneration,
} from "./run/incremental_upstream";
import {
   isRollupOrigin,
   originOfTable,
   pairLeavesOf,
   splitSourceID,
} from "./domain/table_plans";
import { queryTimezoneOf } from "../governance/ir/compiled_model";
import type {
   BuildManifest,
   BuildPlan,
   FreshnessManifest,
   ManifestEntry,
   ObservedColumns,
   RefusedReason,
} from "./domain/types";

type ApiPackage = components["schemas"]["Package"];
type ApiPackageWarning = NonNullable<ApiPackage["warnings"]>[number];

/**
 * Project wire entries to the `sourceEntityId -> { tableName }` map that
 * hydrates models. Freshness fields gate the serve path per query, not hydration.
 */
export function toTableNameManifest(
   entries: FreshnessManifest,
): BuildManifest["entries"] {
   const out: BuildManifest["entries"] = {};
   for (const [sourceEntityId, entry] of Object.entries(entries)) {
      out[sourceEntityId] = { tableName: entry.tableName };
   }
   return out;
}

/** A bound table's path as a person reads it: its parts, unquoted. */
function tableNameOf(name: string | undefined): { tableName?: string } {
   if (!name) return {};
   return { tableName: (tablePathParts(name, "") ?? [name]).join(".") };
}

/** Tries to read a table a bind left unread, before polls alone retry it. */
const UNREAD_RETRY_ATTEMPTS = 10;
/** The first retry's delay; each next one doubles, up to {@link UNREAD_RETRY_MAX_MS}. */
const UNREAD_RETRY_BASE_MS = 1_000;
const UNREAD_RETRY_MAX_MS = 60_000;

/**
 * How long a standalone run's read of the tables it keeps may take in all
 * ({@link PackageMaterialization.holdCarriedToContracts}) before the run
 * starts without the rest. A table not read by then (or whose read failed)
 * is reported `unread`, never moved: a carried one is carried, held only by
 * the bind and by each downstream build's upstream check; an incremental
 * one a delta would advance is reseeded instead (deriveHoldingCarried),
 * since nothing else checks the table a delta writes into.
 */
const CARRIED_READ_BUDGET_MS = 60_000;

/**
 * The refusals a plan makes for what it read of the warehouse, which a later
 * reading may contradict: a `name=` container that did not exist yet, an
 * upstream table whose columns could not be read. A run's own plan that
 * plans such a source finds the held plan out of date
 * ({@link PackageMaterialization.refusalsPlannedBy}).
 */
const REREAD_REFUSALS: ReadonlySet<RefusedReason> = new Set<RefusedReason>([
   "container_not_found",
   "upstream_unread",
]);

/**
 * What {@link PackageMaterialization.holdCarriedToContracts} found: the
 * tables that no longer match their contracts, and those with a contract it
 * did not read (a failed read, the budget, the run's cancel).
 */
interface CarriedHold {
   moved: ReadonlySet<string>;
   unread: ReadonlySet<string>;
}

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

/** The facade as `Package.materialization()` hands it out: without the plan's state. */
/** How long a `/status` digest is reused while what it reads stands. */
const DIGEST_TTL_MS = 5_000;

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
    * The database manifest entries bound now, freshness fields and key
    * checks included: the snapshot's `entries`. Undefined when serving live.
    */
   private databaseEntries: FreshnessManifest | undefined;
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
   /**
    * The same entries as table names only, the manifest models hydrate with
    * and /compile reads. Surfaced on /status so the control plane can confirm
    * a worker bound it.
    */
   private buildManifestEntries: BuildManifest["entries"] | undefined;
   /**
    * What the bind read of each database table's columns from its warehouse
    * ({@link readDatabaseColumns}), for the entries bound with it: one read
    * per table per bind, never per query. Undefined for a bind that read
    * none (a hand-made bind), whose tables are read as their build wrote them.
    */
   private observedColumns: ReadonlyMap<string, ObservedColumns> | undefined;
   /** What the last snapshot found of the observation: tables left out, and why. */
   /** The pending re-read of the tables the last read left unread. */
   /** Set by {@link dispose}: the package is released. */
   private disposed = false;
   /** The capability reads still running, stopped by {@link dispose}. */
   private readonly capabilityRounds = new Set<CapabilityReadRound>();
   private unreadRetry:
      | { timer: ReturnType<typeof setTimeout>; attempt: number }
      | undefined;
   private observedOutcome: {
      unread: UnreadTable[];
      /** Bound tables whose entry carries no column contract (both tiers). */
      contractMissing: string[];
      /** Bound tables that no longer match their contract (both tiers). */
      incompatible: IncompatibleTable[];
   } = {
      unread: [],
      contractMissing: [],
      incompatible: [],
   };
   /** {@link contractVerdicts}, for the snapshot it was read from. */
   private contractVerdictsMemo:
      | { snapshot: Snapshot; verdicts: ReadonlyMap<string, ContractVerdict> }
      | undefined;
   /** Where the last bind read its `storage=` tables (readStorageColumns). */
   private storageSite: StoredTableSite | undefined;
   /**
    * Tables a stored read failed on, by address: failed closed (unread,
    * answered live) until the rebind {@link onIncompatible} starts reads
    * them again. Only that rebind's catalog read, held to each contract,
    * may find one incompatible.
    */
   private readFailed: ReadonlySet<string> = new Set();
   /**
    * Tables a build found altered since their build (reportIncompatible), by
    * address, each with the generation it was judged at
    * (`physicalTableName@builtAt`), bound by the first run that reads it
    * ({@link incompatibleTables}): rebuilt rather than carried until a new
    * generation replaces it. A rebind does not clear them, since a table
    * this package has no binding for is never judged by one; so one
    * generation never fails `schema_incompatible` twice in a row.
    */
   private buildFound = new Map<string, string | undefined>();
   /** The rebind {@link onIncompatible} runs, and whether another is due after it. */
   private rebinding: { again: boolean } | undefined;
   /** The commits in order ({@link commit}): each starts after the last ends. */
   private commitChain: Promise<void> = Promise.resolve();
   /** The checks {@link replanOnCapabilityChange} runs, one at a time. */
   private capabilityChecks: Promise<void> = Promise.resolve();
   /** The snapshot from before a bind that is compiling ({@link servedSnapshot}). */
   private committing: Snapshot | undefined;
   /**
    * What the serve verdicts read of the bound state, as it stood before the
    * commit that is compiling: the verdicts describe the tables queries read,
    * judged by the served copies compiled over them, never new tables against
    * copies that have not compiled for them yet.
    */
   private committingFacts:
      | {
           storageBindings: readonly Binding[];
           databaseEntries: FreshnessManifest | undefined;
           contractVerdicts: ReadonlyMap<string, ContractVerdict>;
        }
      | undefined;
   /**
    * The commit at the next freshness edge ({@link scheduleLapse}): when a
    * bound table's window lapses, the tables a query reads change with no
    * bind, so the served copy is compiled over them then.
    */
   private lapseTimer: ReturnType<typeof setTimeout> | undefined;
   /** The pending re-read of the `storage=` tables the last bind left unread. */
   private storageRetry: ReturnType<typeof setTimeout> | undefined;
   /** The `storage=` entries {@link storageBindings} were made from, by address. */
   private storageEntries: Readonly<Record<string, ManifestEntry>> = {};
   /**
    * What {@link readStorageColumns} read of the bound `storage=` tables, by
    * address: each is then held to its contract. Absent: not read (a spec's
    * bind), and each table with a contract is bound as it is.
    */
   private storageObserved: ReadonlyMap<string, ObservedColumns> | undefined;
   /** The `storage=` bindings a host's or a run's manifest made. */
   private storageBindings: readonly Binding[] = [];
   /**
    * The `lateRows` the bound `storage=` entries carry, by content address:
    * an incremental table's late-row check, which outlives the binding's own
    * shape. The database entries carry theirs on {@link databaseEntries}.
    */
   private storageLateRows: ReadonlyMap<string, LateRows> = new Map();
   /** See {@link setUnprovenGenerations}. */
   private unprovenGenerations: readonly UnprovenGeneration[] = [];
   /** {@link snapshot}, keyed on every fact it is made from. */
   private snapshotMemo:
      | { key: readonly unknown[]; snapshot: Snapshot; signature: string }
      | undefined;
   /** The bindings the models last compiled their served copies over. */
   private publishedBindings: readonly Binding[] | undefined;
   private manifestBindingStatus: "unbound" | "bound" | "bind_failed" =
      "unbound";
   private manifestEntryCount = 0;
   private boundManifestUri: string | null = null;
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
   /**
    * The declined bindings already warned of under the plan they were
    * judged by ({@link logDecline}); a new plan warns afresh.
    */
   private warnedDeclines: { plan: unknown; keys: Set<string> } = {
      plan: undefined,
      keys: new Set(),
   };
   /**
    * The type findings of the bound `storage=` tables a model's own
    * `#@ persist` check does not make ({@link boundTableTypeFindings}), as of
    * the last publish.
    */
   private boundTypeFindings: readonly BoundTableTypeFinding[] = [];
   private preaggregateEntityIdCache:
      | { plan: BuildPlan | null; ids: ReadonlySet<string> }
      | undefined;

   constructor(private readonly owner: PackageMaterializationOwner) {
      this.plan = new PlanLifecycle(owner, () => this.publish());
      this.verdicts = new ServeVerdicts({
         plan: this.plan,
         packageName: () => owner.packageName(),
         environmentName: () => owner.environmentName?.(),
         models: () => owner.models(),
         publishedSurface: () => owner.publishedSurface(),
         snapshot: () => this.servedSnapshot(),
         storageBindings: () =>
            this.committingFacts?.storageBindings ?? this.storageBindings,
         databaseEntries: () =>
            this.committingFacts
               ? this.committingFacts.databaseEntries
               : this.databaseEntries,
         contractVerdicts: () =>
            this.committingFacts?.contractVerdicts ?? this.contractVerdicts(),
         deploymentFacts: () => this.deploymentFacts,
         destinationSchema: (name) => this.serveDestinationSchema?.(name),
         declarationOf: this.declarationLookup,
         persistedViewBuildIDs: () => this.persistedViewBuildIDs(),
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
    * thread ({@link replanOnCapabilityChange}), as a load's is: a connection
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
         await this.capabilitiesRead();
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

   /**
    * What the package is bound to, for `Package.getOperationalFields`: the
    * binding's status and size, its manifest, and the sources served from
    * storage. `origin` marks rows (rollups) whose `sourceName` is in no model
    * file.
    */
   bindingState(): {
      manifestBindingStatus: "unbound" | "bound" | "bind_failed";
      manifestEntryCount: number;
      boundManifestUri: string | null;
      storageServeBindings: NonNullable<ApiPackage["storageServeBindings"]>;
   } {
      return {
         manifestBindingStatus: this.manifestBindingStatus,
         manifestEntryCount: this.manifestEntryCount,
         boundManifestUri: this.boundManifestUri,
         storageServeBindings: this.storageBindings.map((b) => ({
            origin: originOfTable(b.kind, b.sourceIDs?.[0] ?? ""),
            sourceName: b.sourceName,
            storageDestinationName: b.destinationName,
            tablePath: b.tablePath,
         })),
      };
   }

   /**
    * The bound manifest entries as Malloy reads them (each also under its
    * compiler key, underCompilerKeys), or undefined when serving live;
    * reused by /compile.
    */
   getBuildManifestEntries(): BuildManifest["entries"] | undefined {
      if (!this.buildManifestEntries) return undefined;
      return underCompilerKeys(
         { entries: this.buildManifestEntries },
         this.plan.compilerKeys,
      ).entries;
   }

   /**
    * Whether a non-empty database manifest is bound. A pure-storage refresh may
    * skip the recompile only if nothing is substituted now or was before.
    */
   hasBoundTableNameManifest(): boolean {
      return (
         this.buildManifestEntries !== undefined &&
         Object.keys(this.buildManifestEntries).length > 0
      );
   }

   /** Whether `storage=` serve bindings exist, so a refresh whose entries vanished still clears them. */
   hasStorageServeBindings(): boolean {
      return this.storageBindings.length > 0;
   }

   /**
    * The database entries a query may read at `now` (fresh, un-gated, or
    * stale under `stale_ok`), as table names: what /compile reads. Undefined
    * when nothing is bound.
    */
   private getFreshBuildManifest(
      now: number = Date.now(),
   ): BuildManifest["entries"] | undefined {
      if (!this.databaseEntries) return undefined;
      return pin(this.snapshot(), new Date(now)).compilerManifest.entries;
   }

   /**
    * {@link getFreshBuildManifest} as Malloy reads it: each entry also under
    * its compiler key (underCompilerKeys). What a compile is handed.
    */
   getFreshCompilerManifest(
      now: number = Date.now(),
   ): BuildManifest["entries"] | undefined {
      const fresh = this.getFreshBuildManifest(now);
      if (!fresh) return undefined;
      return underCompilerKeys({ entries: fresh }, this.plan.compilerKeys)
         .entries;
   }

   /** Point every model's policy at this package's snapshot; idempotent. */
   wireServingResolvers(): void {
      this.owner.modelPolicy().setServingResolvers({
         snapshot: () => this.servedSnapshot(),
         preaggregateEntityIds: () => this.getPreaggregateEntityIds(),
         materializedTables: () => this.verdicts.tableCatalog(),
         reportIncompatible: (handles) => this.onIncompatible(handles),
      });
   }

   /**
    * The drift handler, for a stored read that found its tables not as their
    * bind found them (a column or the table gone), or a build that found an
    * upstream not as its plan recorded it: fail them closed at once,
    * so every leg declines them and their queries answer live, then read
    * and bind every bound table again, where the one comparator judges each
    * against its contract (an incompatible one stays out, `incompatible`),
    * and derive the build plan again from what that bind holds.
    * One rebind at a time; reports during it start one more after it.
    * Per replica: each finds drift at its own next bind or failed read.
    */
   /**
    * The stored columns bound for the upstream `sourceID` in `destination`
    * (its contract's native types, else its schema), or undefined: what a
    * plan stands in for its table (plan/storage_over_stored.ts).
    */
   boundStorageColumns(
      sourceID: string,
      destination: string,
   ): { name: string; type: string }[] | undefined {
      const binding = this.storageBindings.find(
         (b) =>
            b.destinationName === destination &&
            (b.sourceIDs ?? []).includes(sourceID),
      );
      const entry = binding && this.storageEntries[binding.virtualHandle];
      if (!entry) return undefined;
      const contract = parseContract(entry.contract);
      const columns = contract
         ? contract.columns.map((c) => ({ name: c.name, type: c.nativeType }))
         : (entry.schema ?? []).flatMap((c) =>
              c.name && c.type ? [{ name: c.name, type: c.type }] : [],
           );
      return columns.length > 0 ? columns : undefined;
   }

   /**
    * The column contract bound for the upstream `sourceID` in
    * `destination`, or undefined: what a plan judges a stacked build's
    * compared strings against (domain/string_reads.ts).
    */
   boundStorageContract(
      sourceID: string,
      destination: string,
   ): ColumnContract | undefined {
      const binding = this.storageBindings.find(
         (b) =>
            b.destinationName === destination &&
            (b.sourceIDs ?? []).includes(sourceID),
      );
      const entry = binding && this.storageEntries[binding.virtualHandle];
      return entry ? parseContract(entry.contract) : undefined;
   }

   /**
    * The column contract bound for the table of `sourceID`: in destination
    * `storage` when given ({@link boundStorageContract}), else the database
    * table the plan the bind is served under addresses it at; undefined when
    * none is bound. What a plan judges an extension's build over a pair-table
    * parent by (plan/build_plan.ts).
    */
   boundTableContract(
      sourceID: string,
      storage: string | undefined,
   ): ColumnContract | undefined {
      if (storage !== undefined) {
         return this.boundStorageContract(sourceID, storage);
      }
      const address = (this.plan.servingPlan() ?? this.plan.buildPlan)
         ?.sources?.[sourceID]?.sourceEntityId;
      const entry =
         address === undefined ? undefined : this.databaseEntries?.[address];
      return entry ? parseContract(entry.contract) : undefined;
   }

   /**
    * A build's report that an upstream's table is not what the plan it was
    * planned from recorded (SchemaIncompatibleError): the drift handler.
    */
   reportIncompatible(handles: readonly string[]): void {
      for (const h of handles) {
         if (!this.buildFound.has(h)) this.buildFound.set(h, undefined);
      }
      this.onIncompatible(handles);
   }

   private onIncompatible(handles: readonly string[]): void {
      if (this.disposed) return;
      // The plan was derived from the tables as they were: derived again
      // after the rebind, from what it then binds.
      this.plan.markStale();
      const known = handles.filter((h) => !this.readFailed.has(h));
      if (known.length > 0) {
         this.readFailed = new Set([...this.readFailed, ...known]);
         this.publish();
      }
      if (this.rebinding) {
         this.rebinding.again = true;
         return;
      }
      const run = { again: false };
      this.rebinding = run;
      void (async () => {
         try {
            do {
               run.again = false;
               // Again when the read was discarded, or a read failed since
               // it began: every failed-closed table is read.
               if (!(await this.rebindFromCatalog())) run.again = true;
               await this.plan.refresh(async () => undefined);
            } while (run.again && !this.disposed);
            recordRebind("catalog", "success");
         } catch (err) {
            recordRebind("catalog", "failure");
            logger.warn(
               "Could not read the bound tables again after a stored read failed; they stay answered live until the next bind",
               {
                  packageName: this.owner.packageName(),
                  code: errorCodeOf(err),
               },
            );
         } finally {
            this.rebinding = undefined;
         }
      })();
   }

   /**
    * Read every bound table again, on both tiers, and bind what it finds as
    * one commit, clearing the tables {@link onIncompatible} had failed closed
    * when the reads began. False when another rebind is due: the read was
    * discarded (a bind replaced the entries) or a read failed since.
    */
   private async rebindFromCatalog(): Promise<boolean> {
      // Only the tables failed closed before these reads began are judged
      // by them: one a read failed on since is read by the next rebind.
      const judged = this.readFailed;
      const database = this.databaseEntries;
      const observed =
         database && Object.keys(database).length > 0
            ? await this.readDatabaseColumns(database)
            : undefined;
      const storage = this.storageEntries;
      const storageObserved =
         Object.keys(storage).length > 0
            ? await this.readStorageColumns(storage, this.storageSite)
            : undefined;
      if (this.disposed) return true;
      // A bind that replaced the entries meanwhile discards what was read
      // of them: the tables stay failed closed, for another rebind.
      const applied =
         (!observed || this.databaseEntries === database) &&
         (!storageObserved || this.storageEntries === storage);
      if (!applied) return false;
      await this.commit(() => {
         if (observed) this.observedColumns = observed;
         if (storageObserved) this.storageObserved = storageObserved;
         this.readFailed = new Set(
            [...this.readFailed].filter((h) => !judged.has(h)),
         );
      });
      this.logObservedOutcome();
      // A table still unread (a swap's rename window outlasting the read) is
      // read again with backoff, as a bind's are, and serves once it is.
      if (observed) this.scheduleUnreadRetry(1);
      if (storageObserved) this.scheduleStorageRetry(1);
      return this.readFailed.size === 0;
   }

   /**
    * The snapshot the models read: {@link snapshot}, except while a bind
    * commits ({@link bindCompiled}), when it is the one from before the
    * bind, until every model's served copy has compiled over the new one.
    * So a query never meets tables its served copy has not compiled for, and
    * no verdict read after a bind is pending.
    */
   private servedSnapshot(): Snapshot {
      return this.committing ?? this.snapshot();
   }

   /**
    * Every table this package serves now, as one immutable snapshot: the
    * `storage=` bindings, each kind read off the current plan, the database
    * tables the served copy reads, and the database entries. Memoized on
    * every fact it is made from, and the bindings array is kept while they
    * do not change, so caches keyed by it survive an unrelated rebind.
    */
   snapshot(): Snapshot {
      const plan = this.plan;
      const key = [
         this.storageBindings,
         this.storageObserved,
         this.readFailed,
         this.databaseEntries,
         this.observedColumns,
         plan.buildPlan,
         plan.servingPlan(),
         plan.materializePlans,
         plan.databaseSourceEligibility,
         plan.asOfBuild,
         plan.withdrawn,
         plan.compilerKeys,
         this.owner.models(),
         this.snapshotMode(),
      ];
      const memo = this.snapshotMemo;
      if (memo && memo.key.every((part, i) => part === key[i])) {
         return memo.snapshot;
      }
      const kindOf = this.bindingKinds();
      // Each database table held to the columns its warehouse holds now.
      const observed = applyObservedColumns({
         entries: this.databaseEntries ?? {},
         bindings: this.databaseServeBindings(),
         observed: this.observedColumns,
         declared: (id) => this.driftDeclaration(id),
      });
      // Each `storage=` table held to its contract, as a database one is.
      const stored = holdStorageToContracts({
         bindings: this.storageBindings,
         entries: this.storageEntries,
         observed: this.storageObserved,
      });
      this.observedOutcome = {
         // A table a stored read failed on is unread until the rebind reads
         // it: a failed read is never a verdict on the table (a swap's
         // rename window, a permission, a live table it joined).
         unread: [
            ...observed.unread,
            ...stored.unread,
            ...[...this.readFailed].map((id) => ({
               sourceEntityId: id,
               reason: "not_read" as const,
               detail: "a query's read of it failed; it is read again",
            })),
         ],
         contractMissing: [
            ...observed.contractMissing,
            ...stored.contractMissing,
         ],
         incompatible: [...observed.incompatible, ...stored.incompatible],
      };
      const { addresses, binding: asOfBuild } = this.asOfBuildTables();
      const bindings = [
         ...stored.bindings.map((b) => {
            const kind = kindOf(b);
            return kind === b.kind ? b : { ...b, kind };
         }),
         ...observed.bindings,
      ].map((b) => (asOfBuild(b) ? { ...b, asOfBuild: true } : b));
      // A table a stored read failed on serves nothing until the rebind
      // judges it again.
      const failed = this.readFailed;
      const served =
         failed.size === 0
            ? bindings
            : bindings.filter((b) => !failed.has(b.virtualHandle));
      bindings.splice(0, bindings.length, ...served);
      const signature = JSON.stringify(bindings);
      const entries =
         failed.size === 0
            ? observed.entries
            : Object.fromEntries(
                 Object.entries(observed.entries).filter(
                    ([id]) => !failed.has(id),
                 ),
              );
      const snapshot = makeSnapshot(
         memo && memo.signature === signature
            ? memo.snapshot.bindings
            : Object.freeze(bindings),
         addresses.size === 0
            ? entries
            : Object.fromEntries(
                 Object.entries(entries).map(([id, e]) => [
                    id,
                    addresses.has(id) ? { ...e, asOfBuild: true } : e,
                 ]),
              ),
         plan.withdrawn,
         plan.compilerKeys,
         this.servedContracts(bindings, entries),
         this.snapshotMode(),
      );
      this.snapshotMemo = { key, snapshot, signature };
      return snapshot;
   }

   /**
    * Each served table's column contract, by content address: a `storage=`
    * binding's from its entry, a database table's from its entry. Every one
    * served has one (a table without is never bound).
    */
   private servedContracts(
      bindings: readonly Binding[],
      entries: Readonly<FreshnessManifest>,
   ): Map<string, ColumnContract> {
      const out = new Map<string, ColumnContract>();
      const keep = (id: string, raw: unknown) => {
         if (out.has(id)) return;
         const contract = parseContract(raw);
         if (contract) out.set(id, contract);
      };
      for (const b of bindings) {
         keep(
            b.virtualHandle,
            (b.tier === "storage"
               ? this.storageEntries[b.virtualHandle]
               : (entries[b.virtualHandle] ??
                 this.databaseEntries?.[b.virtualHandle])
            )?.contract,
         );
      }
      for (const [id, entry] of Object.entries(entries))
         keep(id, entry.contract);
      return out;
   }

   /**
    * The tables the plan marks `asOfBuild`, by content address, for the
    * database manifest entries; and whether a binding reads one (one of its
    * sources, or its content address, is one). Read admission answers an
    * access decision over such a table live.
    */
   private asOfBuildTables(): {
      addresses: ReadonlySet<string>;
      binding: (b: Binding) => boolean;
   } {
      const ids = new Set(Object.keys(this.plan.asOfBuild));
      if (ids.size === 0) return { addresses: new Set(), binding: () => false };
      // The plan the bindings and `asOfBuild` are read from: after a failed
      // refresh the current plan is gone, and the last good one still serves.
      const sources = this.plan.servingPlan()?.sources ?? {};
      const addresses = new Set(
         [...ids].flatMap((id) => {
            const address = sources[id]?.sourceEntityId;
            return address ? [address] : [];
         }),
      );
      return {
         addresses,
         binding: (b) =>
            addresses.has(b.virtualHandle) ||
            (b.sourceIDs ?? []).some((id) => ids.has(id)),
      };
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
   markManifestBound(uri: string): void {
      this.boundManifestUri = uri;
      this.manifestBindingStatus = "bound";
      this.clearFailuresOfBoundTables();
   }

   /**
    * Forget the recorded build failure of each address a host's manifest
    * just bound a table for: that table is newer than the failed build.
    */
   private clearFailuresOfBoundTables(): void {
      const bound = new Set(Object.keys(this.databaseEntries ?? {}));
      const sources = this.plan.buildPlan?.sources ?? {};
      for (const binding of this.storageBindings) {
         for (const sourceID of binding.sourceIDs ?? []) {
            const address = sources[sourceID]?.sourceEntityId;
            if (address) bound.add(address);
         }
      }
      this.noteRunOutcome(bound, {});
   }

   /**
    * Record that no manifest is bound and the package serves live: a cleared
    * `manifestLocation` with nothing taking its place. The status otherwise
    * keeps naming a manifest that bound nothing (an empty one) or did not
    * bind (a failed fetch). Binds nothing; a caller with tables bound drops
    * them too.
    */
   markServingLive(): void {
      this.boundManifestUri = null;
      this.manifestBindingStatus = "unbound";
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
    * What a bind's read would observe of each of `ids`' simulated tables:
    * their predicted columns. An address the simulated build did not
    * predict reads `not_found`, so it answers live.
    */
   private simulatedObserved(
      build: SimulatedBuild,
      ids: Iterable<string>,
   ): ReadonlyMap<string, ObservedColumns> {
      const out = new Map<string, ObservedColumns>();
      for (const id of ids) {
         const table = build.tables.get(id);
         out.set(id, table ? table.observed : { unread: "not_found" });
      }
      return out;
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

   /**
    * Mark that a configured `manifestLocation` could not be fetched/bound, so
    * the package is serving live despite intending to be materialized-routed.
    */
   markManifestBindFailed(): void {
      this.manifestBindingStatus = "bind_failed";
   }

   /**
    * Bind a manifest, either half or both, and swap the snapshot every model
    * reads by one reference: a query already routing keeps the one it
    * pinned.
    *
    * - `database`: the database entries, filtered POSITIVELY against the
    *   database eligibility (a miss is dropped, not fatal) and quoted for
    *   their dialects; an empty map reverts that tier to live. With
    *   `databaseAsGiven`, recorded as given: a reload that recompiled every
    *   model against them, which relies on the per-query `#(authorize)`
    *   graft, not on this filter.
    * - `storage`: the `storage=` entries a host vouches for, minus any this
    *   package's eligibility gate refuses and any built from another
    *   definition of their source. The host knows WHICH table backs a source,
    *   not WHETHER a frozen table may serve it: only a compile knows that.
    */
   /**
    * {@link bind}, as a bind's commit: every model's served copy is compiled
    * over the new tables before they are swapped in, and the models read
    * the tables from before the bind until then. Every server bind commits
    * this way; a spec's direct {@link bind} compiles after the swap, as it
    * always has.
    */
   async bindCompiled(update: Parameters<PackageMaterialization["bind"]>[0]) {
      await this.commit(() => this.applyBind(update), update.models);
      this.afterBind(update);
   }

   /**
    * Make `change` to the bound state and publish it as one commit: every
    * model's served copy compiles over the new snapshot while the models go
    * on reading the one from before (`servedSnapshot`), then the two swap.
    */
   private commit(change: () => void, models?: "installed"): Promise<void> {
      // One commit at a time: a second, started while the first's served
      // copies compile, would snapshot the first's new state, skip its own
      // compile, and clear `committing` before the first's copies exist.
      const run = this.commitChain.then(() => this.commitNow(change, models));
      this.commitChain = run.catch(() => undefined);
      return run;
   }

   private async commitNow(change: () => void, models?: "installed") {
      const before = this.snapshot();
      this.committingFacts = {
         storageBindings: this.storageBindings,
         databaseEntries: this.databaseEntries,
         contractVerdicts: this.contractVerdicts(),
      };
      this.committing = before;
      try {
         change();
         const next = this.snapshot();
         // How each model's sources compare strings, read again on every
         // commit that serves a table, and for models a reload just
         // installed: read admission looks it up per query. Started, never
         // awaited: a warehouse catalog read must not hold a commit (or a
         // reload), and a query waits for a read still running only as long
         // as `stringCapabilitiesOf` bounds it.
         if (
            models ||
            next.bindings.length > 0 ||
            Object.keys(next.entries).length > 0
         ) {
            const loaded = [...this.owner.models().values()];
            for (const model of loaded) {
               model.setStringCapabilityReader(readStringCapabilitiesLogged);
               model.setScopeFactsRecorder(recordScopeFacts);
            }
            void this.readCapabilities(loaded).then(() =>
               this.capabilitiesRead(),
            );
         }
         if (next.bindings !== this.publishedBindings || models) {
            this.publishedBindings = next.bindings;
            await Promise.all(
               [...this.owner.models().values()].map(async (model) => {
                  this.setServedCopyContextOn(model);
                  await model.prepareServedCopyOver(next);
               }),
            );
            this.bindTypeFindings(next.bindings);
         }
         // What each source's gates and row scope read, over this commit's
         // tables: a commit that changes only the manifest entries (a
         // database table) is a new snapshot too.
         if (next.bindings.length > 0 || Object.keys(next.entries).length > 0) {
            for (const model of this.owner.models().values()) {
               await model.recordScopeFactsOver(next);
            }
         }
      } finally {
         this.committing = undefined;
         this.committingFacts = undefined;
         this.scheduleLapse();
      }
   }

   /**
    * Arm the commit at the next instant a bound table stops being read (its
    * freshness window lapses, and its fallback does not serve stale): the
    * bindings a query pins change then with no bind, so each model's served
    * copy, its problems and its scope facts are compiled over the tables
    * read from that edge, as a bind's commit compiles them. Re-armed after
    * every commit; one timer per package, never holding the process open.
    */
   private scheduleLapse(): void {
      if (this.lapseTimer) clearTimeout(this.lapseTimer);
      this.lapseTimer = undefined;
      if (this.disposed) return;
      const now = Date.now();
      let edge: number | undefined;
      for (const b of this.snapshot().bindings) {
         const at = stopsReadAt({
            dataAsOf: b.freshAsOf,
            freshnessWindowSeconds: b.freshnessWindowSeconds,
            freshnessFallback: b.freshnessFallback,
         });
         if (
            at !== undefined &&
            at > now &&
            (edge === undefined || at < edge)
         ) {
            edge = at;
         }
      }
      if (edge === undefined) return;
      // setTimeout's longest delay; a later edge re-arms when this fires.
      const delay = Math.min(edge - now, 2_147_483_647);
      const timer = setTimeout(() => {
         this.lapseTimer = undefined;
         const run = this.commitChain.then(() => this.commitLapse());
         this.commitChain = run.catch(() => undefined);
      }, delay);
      (timer as { unref?: () => void }).unref?.();
      this.lapseTimer = timer;
   }

   /** The commit {@link scheduleLapse} arms: every model compiled over the tables read now. */
   private async commitLapse(): Promise<void> {
      if (this.disposed) return;
      try {
         await this.inCapabilityRound((round) =>
            Promise.all(
               [...this.owner.models().values()].map((model) =>
                  model.prepareServedCopy(round),
               ),
            ),
         );
         recordRebind("lapse", "success");
      } catch (err) {
         recordRebind("lapse", "failure");
         throw err;
      } finally {
         this.scheduleLapse();
      }
   }

   bind(update: {
      database?: FreshnessManifest;
      databaseAsGiven?: boolean;
      /**
       * What {@link readDatabaseColumns} read of `database`'s tables: each
       * table is then read as its warehouse holds it now. Every server bind
       * passes it; absent, the tables are read as their builds wrote them.
       */
      observed?: ReadonlyMap<string, ObservedColumns>;
      storage?: Record<string, ManifestEntry>;
      /**
       * What {@link readStorageColumns} read of `storage`'s tables: each is
       * then held to its contract. Every server bind passes it.
       */
      storageObserved?: ReadonlyMap<string, ObservedColumns>;
      /** Where `storageObserved` was read, for its retry. */
      storageSite?: StoredTableSite;
      /** Models a reload just installed: publish to them even when the bindings did not move. */
      models?: "installed";
   }): void {
      this.applyBind(update);
      this.publish(update.models);
      this.afterBind(update);
   }

   /**
    * `entries`, each given the key checks its contract records
    * (`keyUniquenessOfContract`): the rollup and source checks, and a pair
    * table's leaf checks, named through the current plan's pair paths, all
    * under the primary keys the models declare now. The contract is the one
    * store of key verdicts, for a table this server built and one a host
    * built alike; a verdict an entry brings any other way is dropped. Read
    * again on every bind and every change of the models, never kept: a
    * primary key the models moved finds no check recorded under it, and its
    * joins to rollups and through pair tables answer live.
    */
   private withRecordedKeyChecks<
      E extends { contract?: unknown; keyUniqueness?: unknown },
   >(entries: Readonly<Record<string, E>>): Readonly<Record<string, E>> {
      let sources: KeyedSource[] | undefined;
      let leaves:
         | ReadonlyMap<string, ReturnType<typeof pairLeavesOf>>
         | undefined;
      let out: Record<string, E> | undefined;
      for (const [id, entry] of Object.entries(entries)) {
         let keyUniqueness;
         if (entry.contract !== undefined) {
            sources ??= this.keyedSources();
            leaves ??= this.pairLeavesByAddress();
            keyUniqueness = keyUniquenessOfContract(
               entry.contract,
               sources,
               leaves.get(id),
            );
         }
         if (!keyUniqueness && entry.keyUniqueness === undefined) continue;
         out ??= { ...entries };
         if (keyUniqueness) {
            out[id] = { ...entry, keyUniqueness };
         } else {
            const { keyUniqueness: _stale, ...rest } = entry;
            out[id] = rest as E;
         }
      }
      return out ?? entries;
   }

   /** Each pair table's leaves in the current plan ({@link pairLeavesOf}), by the table's content address. */
   private pairLeavesByAddress(): Map<string, ReturnType<typeof pairLeavesOf>> {
      const out = new Map<string, ReturnType<typeof pairLeavesOf>>();
      const plans = this.plan.materializePlans;
      for (const [sourceID, source] of Object.entries(
         this.plan.buildPlan?.sources ?? {},
      )) {
         const plan = plans[sourceID];
         const leaves = plan ? pairLeavesOf(plan) : [];
         if (leaves.length > 0) out.set(source.sourceEntityId, leaves);
      }
      return out;
   }

   /** Every source the models declare with a primary key, as a contract's key checks name it. */
   private keyedSources(): KeyedSource[] {
      const packagePath = this.owner.packagePath();
      const bySourceID = new Map<string, KeyedSource>();
      for (const model of this.owner.models().values()) {
         // An empty or markdown-only notebook has no model definition.
         const contents: Record<string, unknown> =
            model.getModelDef()?.contents ?? {};
         for (const def of Object.values(contents)) {
            const { sourceID, primaryKey } = def as {
               sourceID?: unknown;
               primaryKey?: unknown;
            };
            if (
               typeof sourceID !== "string" ||
               typeof primaryKey !== "string" ||
               bySourceID.has(sourceID)
            ) {
               continue;
            }
            bySourceID.set(sourceID, {
               sourceID,
               relativeID: packageRelativeSourceID(packagePath, sourceID),
               primaryKey,
            });
         }
      }
      return [...bySourceID.values()];
   }

   /** {@link bind}'s change of the bound state, before any publish. */
   private applyBind(update: Parameters<PackageMaterialization["bind"]>[0]) {
      if (update.database) {
         const database = this.withRecordedKeyChecks(update.database);
         this.adoptDatabase(
            update.databaseAsGiven ? database : this.admitDatabase(database),
         );
         this.observedColumns = update.observed;
         this.cancelUnreadRetry();
      }
      if (update.storage) {
         const storage = this.withRecordedKeyChecks(update.storage);
         this.storageEntries = storage;
         this.storageObserved = update.storageObserved;
         this.storageSite = update.storageSite;
         this.cancelStorageRetry();
         this.storageBindings = this.admitStorage(storage);
         this.storageLateRows = new Map(
            Object.entries(storage).flatMap(([id, entry]) =>
               entry.lateRows ? [[id, entry.lateRows]] : [],
            ),
         );
      } else if (update.models) {
         // New models may declare other primary keys: the `storage=`
         // tables' key checks are read off their contracts again, under them.
         const before = this.storageEntries;
         const storage = this.withRecordedKeyChecks(before);
         if (storage !== before) {
            this.storageEntries = storage;
            this.storageBindings = this.storageBindings.map((b) => {
               const entry = storage[b.virtualHandle];
               return entry && entry !== before[b.virtualHandle]
                  ? withEntryKeyChecks(b, entry)
                  : b;
            });
         }
      }
   }

   /** {@link bind}'s logs and retries, once the bound state is published. */
   private afterBind(update: Parameters<PackageMaterialization["bind"]>[0]) {
      if (update.storage && update.storageObserved) {
         this.scheduleStorageRetry(1);
      }
      if (update.database && update.observed) {
         this.logObservedOutcome();
         this.scheduleUnreadRetry(1);
      }
   }

   /**
    * Whether the bound database tables include one the bind could not read
    * (it answers live): a poll that finds the manifest unchanged binds again
    * rather than skip, so the table is read once it can be. A bind still
    * committing counts as unread: its tables are not yet the ones read.
    */
   hasUnreadDatabaseTables(): boolean {
      return this.committing !== undefined || this.knownUnread().length > 0;
   }

   /**
    * The unread tables this package reads: an entry whose address its plan
    * or a served binding names. A manifest entry for a table no source here
    * reads (another definition's) is neither warned of nor rebound for.
    */
   private knownUnread(): UnreadTable[] {
      this.snapshot();
      // The bindings before the observation leaves the unread ones out.
      const known = new Set<string>(
         this.databaseServeBindings().map((b) => b.virtualHandle),
      );
      for (const source of Object.values(
         (this.plan.servingPlan() ?? this.plan.buildPlan)?.sources ?? {},
      )) {
         if (source.sourceEntityId) known.add(source.sourceEntityId);
      }
      return this.observedOutcome.unread.filter((u) =>
         known.has(u.sourceEntityId),
      );
   }

   /**
    * The package is released: cancel the unread tables' retry, and schedule
    * none after it, so no timer outlives its package.
    */
   dispose(): void {
      this.disposed = true;
      for (const round of this.capabilityRounds) round.stop();
      this.capabilityRounds.clear();
      if (this.lapseTimer) clearTimeout(this.lapseTimer);
      this.lapseTimer = undefined;
      this.cancelUnreadRetry();
      this.cancelStorageRetry();
   }

   private cancelStorageRetry(): void {
      if (this.storageRetry) clearTimeout(this.storageRetry);
      this.storageRetry = undefined;
   }

   /**
    * Read again, with the database tier's backoff, the `storage=` tables the
    * last bind left unread (a destination read that failed), so a transient
    * failure does not keep a table live until something else binds. Stops
    * when every table reads, when a bind replaces these entries, or after
    * {@link UNREAD_RETRY_ATTEMPTS} tries.
    */
   private scheduleStorageRetry(attempt: number): void {
      this.cancelStorageRetry();
      const observed = this.storageObserved;
      const entries = this.storageEntries;
      if (this.disposed || !observed) return;
      const unread = Object.keys(entries).filter((id) => {
         const o = observed.get(id);
         return o !== undefined && "unread" in o;
      });
      if (!this.retryDue("storage", attempt, unread.length)) return;
      const delay = Math.min(
         UNREAD_RETRY_BASE_MS * 2 ** (attempt - 1),
         UNREAD_RETRY_MAX_MS,
      );
      const timer = setTimeout(() => {
         void (async () => {
            const current = () =>
               !this.disposed &&
               this.storageEntries === entries &&
               this.storageObserved === observed;
            if (!current()) return;
            const reread = await this.readStorageColumns(
               Object.fromEntries(unread.map((id) => [id, entries[id]])),
               this.storageSite,
               "retry",
            );
            if (!current()) return;
            const next = new Map(observed);
            for (const [id, o] of reread) next.set(id, o);
            await this.retryCommit(() => {
               this.storageObserved = next;
            });
            this.scheduleStorageRetry(attempt + 1);
         })();
      }, delay);
      (timer as { unref?: () => void }).unref?.();
      this.storageRetry = timer;
   }

   /**
    * Whether to arm retry `attempt` of a tier's unread tables, counting it
    * (`publisher_materialization_read_retry_total`): `recovered` when a
    * retry left nothing unread, `exhausted` (and a warning naming the
    * package) when the last try still left some, else `scheduled`.
    */
   private retryDue(tier: BuildTier, attempt: number, unread: number): boolean {
      if (unread === 0) {
         if (attempt > 1) recordReadRetry(tier, "recovered");
         return false;
      }
      if (attempt > UNREAD_RETRY_ATTEMPTS) {
         recordReadRetry(tier, "exhausted");
         logger.warn(
            "Gave up reading bound tables again; they answer live until the next bind",
            {
               packageName: this.owner.packageName(),
               tier,
               attempts: UNREAD_RETRY_ATTEMPTS,
               tableCount: unread,
            },
         );
         return false;
      }
      recordReadRetry(tier, "scheduled");
      return true;
   }

   /** A retry's commit of what it read, counted as a rebind. */
   private async retryCommit(apply: () => void): Promise<void> {
      try {
         await this.commit(apply);
      } catch (err) {
         recordRebind("retry", "failure");
         throw err;
      }
      recordRebind("retry", "success");
   }

   private cancelUnreadRetry(): void {
      if (this.unreadRetry) clearTimeout(this.unreadRetry.timer);
      this.unreadRetry = undefined;
   }

   /**
    * Read again, with backoff, the tables this bind left unread (a read that
    * failed or timed out), so a transient failure does not keep a table live
    * until something else binds. Stops when every table is read, when a bind
    * replaces these entries, or after {@link UNREAD_RETRY_ATTEMPTS} tries.
    */
   private scheduleUnreadRetry(attempt: number): void {
      this.cancelUnreadRetry();
      if (this.disposed) return;
      const observed = this.observedColumns;
      const entries = this.databaseEntries;
      if (!observed || !entries) return;
      // Only tables a source here reads: another definition's never is.
      const unread = this.knownUnread()
         .map((u) => u.sourceEntityId)
         .filter((id) => {
            const o = observed.get(id);
            return (
               o !== undefined && "unread" in o && Object.hasOwn(entries, id)
            );
         });
      if (!this.retryDue("database", attempt, unread.length)) return;
      const delay = Math.min(
         UNREAD_RETRY_BASE_MS * 2 ** (attempt - 1),
         UNREAD_RETRY_MAX_MS,
      );
      const timer = setTimeout(() => {
         void this.retryUnread(entries, observed, unread, attempt);
      }, delay);
      (timer as { unref?: () => void }).unref?.();
      this.unreadRetry = { timer, attempt };
   }

   private async retryUnread(
      entries: FreshnessManifest,
      observed: ReadonlyMap<string, ObservedColumns>,
      unread: string[],
      attempt: number,
   ): Promise<void> {
      const current = () =>
         !this.disposed &&
         this.databaseEntries === entries &&
         this.observedColumns === observed;
      if (!current()) return;
      const reread = await this.readDatabaseColumns(
         Object.fromEntries(unread.map((id) => [id, entries[id]])),
         "retry",
      );
      // A bind while the read ran replaced what it was reading for.
      if (!current()) return;
      const next = new Map(observed);
      for (const [id, o] of reread) next.set(id, o);
      await this.retryCommit(() => {
         this.observedColumns = next;
      });
      // Only what this retry read: the rest was logged and counted already.
      this.logObservedOutcome(new Set(unread));
      this.scheduleUnreadRetry(attempt + 1);
   }

   /**
    * Read each database table's columns from its warehouse, for a bind of
    * `entries` ({@link bind}'s `observed`): one schema read per table, on
    * the connection its entry names (else its plan source's). A table whose
    * read fails is answered live at that bind, with a warning.
    */
   async readDatabaseColumns(
      entries: FreshnessManifest,
      /** Who reads, for `publisher_materialization_table_read_total`. */
      trigger: TableReadTrigger = "bind",
   ): Promise<ReadonlyMap<string, ObservedColumns>> {
      // Simulated tables do not exist: the read answers their prediction.
      if (this.simulation) {
         return this.simulatedObserved(this.simulation, Object.keys(entries));
      }
      const observed = await this.readDatabaseTables(entries);
      recordTableReads(trigger, "database", observed.values());
      return observed;
   }

   private readDatabaseTables(
      entries: FreshnessManifest,
   ): Promise<ReadonlyMap<string, ObservedColumns>> {
      const planConnections = new Map<string, string>();
      for (const source of Object.values(this.plan.buildPlan?.sources ?? {})) {
         if (source.sourceEntityId && source.connectionName) {
            planConnections.set(source.sourceEntityId, source.connectionName);
         }
      }
      return observedDatabaseColumns({
         entries,
         connectionNameOf: (id) =>
            entries[id]?.connectionName ?? planConnections.get(id),
         connection: (name) => this.owner.connection(name),
      });
   }

   /**
    * Hold each table a standalone run may carry (`prior`) to its contract
    * as it is now, as a bind would: one schema read per table, database
    * tables on their warehouse, `storage=` tables through their destination
    * (`site`). The bind last held them when it bound, so a table altered
    * since (an out-of-band `ALTER`, a column dropped and re-added) would
    * otherwise be carried, and a downstream built over it. Each that no
    * longer matches goes to the drift handler ({@link reportIncompatible}),
    * so {@link incompatibleTables} names it and the run rebuilds it in full.
    * A table with no contract is left to `rebuiltInFull`. The reads share
    * one budget ({@link CARRIED_READ_BUDGET_MS}) and stop at `signal`: a
    * table not read in time, or whose read failed, is never judged moved,
    * and is returned `unread` for the caller to decide (deriveHoldingCarried
    * reseeds an incremental one rather than advance it).
    */
   async holdCarriedToContracts(
      prior: Readonly<Record<string, ManifestEntry>>,
      site?: StoredTableSite,
      options: { budgetMs?: number; signal?: AbortSignal } = {},
   ): Promise<CarriedHold> {
      if (Object.keys(prior).length === 0) {
         return { moved: new Set(), unread: new Set() };
      }
      const { tableNameManifest, storageEntries } = splitManifestEntries(
         { ...prior },
         `prior entries (package ${this.owner.packageName()})`,
         { quiet: true },
      );
      const observed = new Map<string, ObservedColumns>();
      // Each tier's read lands only while the budget lasts: one that ends
      // after it, or fails, leaves its tables unread, never judged moved.
      let open = true;
      const land = (read: Promise<ReadonlyMap<string, ObservedColumns>>) =>
         read.then(
            (found) => {
               if (open) for (const [id, o] of found) observed.set(id, o);
            },
            () => undefined,
         );
      const reads: Promise<void>[] = [];
      if (Object.keys(tableNameManifest).length > 0) {
         reads.push(land(this.readDatabaseColumns(tableNameManifest, "run")));
      }
      if (Object.keys(storageEntries).length > 0) {
         reads.push(land(this.readStorageColumns(storageEntries, site, "run")));
      }
      const { signal } = options;
      const budgetMs = options.budgetMs ?? CARRIED_READ_BUDGET_MS;
      let timer: ReturnType<typeof setTimeout> | undefined;
      let stop: (() => void) | undefined;
      const outcome = await Promise.race([
         Promise.all(reads).then(() => "read" as const),
         new Promise<"budget" | "aborted">((resolve) => {
            timer = setTimeout(() => resolve("budget"), budgetMs);
            (timer as { unref?: () => void }).unref?.();
            stop = () => resolve("aborted");
            if (signal?.aborted) stop();
            else signal?.addEventListener("abort", stop, { once: true });
         }),
      ]);
      open = false;
      clearTimeout(timer);
      if (stop) signal?.removeEventListener("abort", stop);
      if (outcome === "aborted") {
         return { moved: new Set(), unread: new Set(Object.keys(prior)) };
      }
      if (outcome === "budget") {
         logger.warn(
            "The read of the tables a run would carry ran past its budget; the run carries the tables it did not read, and each build still checks its upstreams",
            {
               packageName: this.owner.packageName(),
               budgetMs,
               tables: Object.keys(prior).length,
               unread: Object.keys(prior).filter((id) => !observed.has(id))
                  .length,
            },
         );
      }
      const found: string[] = [];
      const unread = new Set<string>();
      for (const [id, entry] of Object.entries(prior)) {
         const contract = parseContract(entry.contract);
         const read = observed.get(id);
         if (!contract) continue;
         if (!read || "unread" in read) {
            unread.add(id);
            continue;
         }
         const verdict = compatible(contract, read);
         if (verdict.ok) continue;
         found.push(id);
         recordIncompatibleDetected("run", verdict.code);
         logger.warn(
            "A table a run would carry no longer matches the column contract its build recorded, so the run rebuilds it in full",
            {
               packageName: this.owner.packageName(),
               sourceEntityId: id,
               reason: "incompatible",
               code: verdict.code,
               columns: verdict.columns,
            },
         );
      }
      if (found.length > 0) this.reportIncompatible(found);
      return { moved: new Set(found), unread };
   }

   /**
    * The tables a standalone run rebuilds in full rather than carry, by
    * address: each a bind found incompatible with its contract or a stored
    * read failed closed, and each a build found altered since its build
    * while `prior` (the entries the run would carry) still holds that
    * generation. The first run to read a build's report binds it to the
    * generation it would have carried.
    */
   incompatibleTables(
      prior?: Readonly<Record<string, ManifestEntry>>,
   ): ReadonlySet<string> {
      const out = new Set(
         [...this.contractVerdicts()]
            .filter(([, v]) => v.reason === "incompatible")
            .map(([id]) => id),
      );
      for (const [id, judged] of [...this.buildFound]) {
         const entry = prior?.[id];
         if (!prior) {
            out.add(id);
            continue;
         }
         const generation =
            entry && `${entry.physicalTableName}@${entry.builtAt ?? ""}`;
         if (generation === undefined) {
            this.buildFound.delete(id);
         } else if (judged === undefined || judged === generation) {
            this.buildFound.set(id, generation);
            out.add(id);
         } else {
            this.buildFound.delete(id);
         }
      }
      return out;
   }

   /**
    * The bound tables the bind held to their contracts and left out, by
    * address, with the generation judged: the `contract_missing` and
    * `incompatible` serve verdicts. Memoized on the snapshot, so the serve
    * verdicts' own memo keys on it.
    */
   private contractVerdicts(): ReadonlyMap<string, ContractVerdict> {
      const snapshot = this.snapshot();
      if (this.contractVerdictsMemo?.snapshot === snapshot) {
         return this.contractVerdictsMemo.verdicts;
      }
      const tableOf = (id: string) => {
         const database = this.databaseEntries?.[id];
         const stored = this.storageEntries[id];
         return {
            physicalTableName:
               stored?.physicalTableName ?? database?.tableName ?? "",
            builtAt: stored?.builtAt ?? database?.builtAt,
         };
      };
      const verdicts = new Map<string, ContractVerdict>();
      for (const id of this.observedOutcome.contractMissing) {
         const t = tableOf(id);
         verdicts.set(id, {
            reason: "contract_missing",
            physicalTableName: t.physicalTableName,
            ...(t.builtAt ? { builtAt: t.builtAt } : {}),
         });
      }
      // A table withdrawn because an upstream it was built from changed
      // since (a load or publish that could not recompile): incompatible,
      // its upstream altered. One withdrawn because that upstream could not
      // be read is not known to have changed: `upstream_unread`.
      const unread = this.plan.withdrawnUnread;
      for (const id of this.plan.withdrawn) {
         const t = tableOf(id);
         if (!t.physicalTableName) continue;
         verdicts.set(id, {
            physicalTableName: t.physicalTableName,
            ...(t.builtAt ? { builtAt: t.builtAt } : {}),
            ...(unread.has(id)
               ? { reason: "upstream_unread" as const }
               : {
                    reason: "incompatible" as const,
                    incompatibility: { code: "upstream_altered", columns: [] },
                 }),
         });
      }
      for (const i of this.observedOutcome.incompatible) {
         verdicts.set(i.sourceEntityId, {
            reason: "incompatible",
            physicalTableName:
               this.storageEntries[i.sourceEntityId]?.physicalTableName ??
               i.tableName,
            ...(i.builtAt ? { builtAt: i.builtAt } : {}),
            incompatibility: { code: i.code, columns: i.columns },
         });
      }
      this.contractVerdictsMemo = { snapshot, verdicts };
      return verdicts;
   }

   /**
    * Read each `storage=` table's columns and collations through its
    * destination, as its build's session read them (its `DESCRIBE`, no
    * DuckLake rewrite, and its definition's collations), for a bind of
    * `entries` ({@link bind}'s `storageObserved`). A table whose read fails
    * is unread: answered live, never judged incompatible.
    */
   async readStorageColumns(
      entries: Record<string, ManifestEntry>,
      /**
       * The environment's destinations: each table is read on a destination
       * session of its own, the catalog as it is now, as its build's session
       * read it. Absent (a spec's package), through the serve connection.
       */
      site?: StoredTableSite,
      /** Who reads, for `publisher_materialization_table_read_total`. */
      trigger: TableReadTrigger = "bind",
   ): Promise<ReadonlyMap<string, ObservedColumns>> {
      // Simulated tables do not exist: the read answers their prediction.
      if (this.simulation) {
         return this.simulatedObserved(this.simulation, Object.keys(entries));
      }
      const observed = await this.readStorageTables(entries, site);
      recordTableReads(trigger, "storage", observed.values());
      return observed;
   }

   private async readStorageTables(
      entries: Record<string, ManifestEntry>,
      site?: StoredTableSite,
   ): Promise<ReadonlyMap<string, ObservedColumns>> {
      if (site) return readStoredEntries(site, entries);
      const config = this.serveDestinationConfig?.();
      const tables = Object.entries(entries).flatMap(([id, entry]) =>
         entry.storageDestinationName
            ? [
                 {
                    key: id,
                    connectionName: entry.storageDestinationName,
                    tableName: storageTablePath(
                       entry.storageDestinationName,
                       entry.physicalTableName,
                       this.serveDestinationSchema?.(
                          entry.storageDestinationName,
                       ),
                    ),
                 },
              ]
            : [],
      );
      if (tables.length === 0) return new Map();
      const connection = async (name: string) => {
         if (!config) throw new Error("no storage destinations configured");
         return config.connections.lookupConnection(name);
      };
      // One after the other: one connection runs one statement at a time.
      const columns = await readTableColumns({
         tables,
         connection,
         asDescribed: true,
         concurrency: 1,
      });
      const collations = await readTableCollations({
         tables,
         connection,
         concurrency: 1,
      });
      return withCollations(tables, columns, collations);
   }

   /**
    * Log and count what the bind's column read found: tables with no
    * contract, tables that no longer match theirs, and tables it could not
    * read. `only`: the tables a retry read again, so a table is counted and
    * logged once per read of it.
    */
   private logObservedOutcome(only?: ReadonlySet<string>): void {
      const read = (id: string) => only === undefined || only.has(id);
      for (const id of this.observedOutcome.contractMissing) {
         if (!read(id)) continue;
         logger.warn(
            "A bound table's entry carries no column contract, so it is not served from; its sources answer live until a build rebuilds it in full",
            {
               packageName: this.owner.packageName(),
               sourceEntityId: id,
               reason: "contract_missing",
            },
         );
      }
      for (const table of this.observedOutcome.incompatible) {
         if (!read(table.sourceEntityId)) continue;
         recordIncompatibleDetected("bind", table.code);
         logger.warn(
            "A bound table no longer matches the column contract its build recorded, so it is not served from; its sources answer live until a build rebuilds it",
            {
               packageName: this.owner.packageName(),
               sourceEntityId: table.sourceEntityId,
               reason: "incompatible",
               code: table.code,
               columns: table.columns,
            },
         );
      }
      for (const miss of this.observedOutcome.unread) {
         if (!read(miss.sourceEntityId)) continue;
         logger.warn(
            "Could not read a database table's column types at bind; its sources answer live, and it is read again",
            {
               packageName: this.owner.packageName(),
               sourceEntityId: miss.sourceEntityId,
               reason: miss.reason,
            },
         );
      }
   }

   /** The database entries bound now, by identity: a bind replaces them wholesale. */
   boundDatabaseEntries(): FreshnessManifest | undefined {
      return this.databaseEntries;
   }

   /**
    * Drop the passed key checks bound for these content addresses: a run is
    * about to write their tables, so what a check found over the rows before
    * no longer describes them. They are stripped from the entries' contracts
    * ({@link contractWithoutPassedKeys}), the one store every bind reads, so
    * no later bind before the run's own (a reload's, for one) reads them
    * back. A check that found its key repeated, or could not run, stays: it
    * only declines. The routing itself is kept; a join that needs a passed
    * check answers live until the run binds a new one.
    */
   forgetKeyUniqueness(sourceEntityIds: Iterable<string>): void {
      const ids = new Set(sourceEntityIds);
      const storage = withoutPassedKeysAt(this.storageEntries, ids);
      if (storage !== this.storageEntries) {
         const rechecked = this.withRecordedKeyChecks(storage);
         this.storageEntries = rechecked;
         this.storageBindings = this.storageBindings.map((b) => {
            const entry = rechecked[b.virtualHandle];
            return ids.has(b.virtualHandle) && entry
               ? withEntryKeyChecks(b, entry)
               : b;
         });
      }
      const database =
         this.databaseEntries && withoutPassedKeysAt(this.databaseEntries, ids);
      if (database && database !== this.databaseEntries) {
         this.databaseEntries = this.withRecordedKeyChecks(database);
      }
      this.publish();
   }

   /** Store the database entries; an empty map reverts to live (unbound). */
   private adoptDatabase(entries: FreshnessManifest): void {
      const count = Object.keys(entries).length;
      this.databaseEntries = count > 0 ? entries : undefined;
      this.buildManifestEntries =
         count > 0 ? toTableNameManifest(entries) : undefined;
      this.manifestEntryCount = count;
      this.manifestBindingStatus = count > 0 ? "bound" : "unbound";
      if (count === 0) {
         this.boundManifestUri = null;
      }
   }

   /** The database entries the bind admits, logging and counting the rest. */
   private admitDatabase(entries: FreshnessManifest): FreshnessManifest {
      const eligibility = this.plan.databaseSourceEligibility;
      const dialects = new Map<string, string>();
      for (const source of Object.values(this.plan.buildPlan?.sources ?? {})) {
         if (source.sourceEntityId && source.dialect) {
            dialects.set(source.sourceEntityId, source.dialect);
         }
      }
      const admitted = bindDatabaseEntries({ entries, eligibility, dialects });
      for (const _entry of Object.keys(admitted.entries)) recordSourceBound();
      for (const decline of admitted.declined) {
         recordSourceDeclined(decline.reason);
         this.logDecline(
            `database\u0000${decline.sourceEntityId}\u0000${decline.reason}`,
            "Refusing a database serve binding: the source is not eligible to be served from a materialized table",
            {
               packageName: this.owner.packageName(),
               sourceEntityId: decline.sourceEntityId,
               // The decline's code: its text can name a host's table.
               reason: decline.reason,
            },
         );
      }
      if (eligibility === undefined && admitted.declined.length > 0) {
         // The whole default tier just reverted to live, not one source.
         logger.warn(
            "Database serve bindings dropped package-wide: the build plan never computed, so no source could be examined for eligibility",
            {
               packageName: this.owner.packageName(),
               droppedCount: admitted.declined.length,
            },
         );
      }
      return admitted.entries;
   }

   /**
    * Log a declined binding: warned the first time under a plan, then at
    * debug, since a rebind of an unchanged manifest (a poll) declines the
    * same entries again. A new plan (a reload, a refresh) warns again, so a
    * decline that comes back after a fix is seen.
    */
   private logDecline(
      key: string,
      message: string,
      fields: Record<string, unknown>,
   ): void {
      const plan = this.plan.buildPlan;
      if (this.warnedDeclines.plan !== plan) {
         this.warnedDeclines = { plan, keys: new Set() };
      }
      if (this.warnedDeclines.keys.has(key)) {
         logger.debug(message, fields);
         return;
      }
      this.warnedDeclines.keys.add(key);
      logger.warn(message, fields);
   }

   /** The `storage=` bindings the bind admits, logging the rest. */
   private admitStorage(entries: Record<string, ManifestEntry>): Binding[] {
      const admitted = bindStorageEntries({
         entries,
         plan: this.plan.servingPlan(),
         destinationSchema: this.serveDestinationSchema,
         eligibility: this.plan.sourceEligibility,
         kindOf: this.bindingKinds(),
      });
      // Once per stored table: a source's alias names share its binding's
      // virtual handle.
      for (const _table of new Set(
         admitted.bindings.map((b) => b.virtualHandle),
      ))
         recordSourceBound();
      recordBindRenamedEntries(admitted.renamed);
      // A source the plan refused has no address to match: its entry was
      // built under a plan that planned it (a run's own, a host's), not
      // from another definition. A manifest entry names its source only by
      // name, so refusals are matched by name, each reason its sourceIDs
      // give (two models may declare one name).
      const refusedByName = new Map<string, Set<RefusedReason>>();
      for (const r of Object.values(
         this.plan.servingPlan()?.refusedSources ?? {},
      )) {
         const reasons = refusedByName.get(r.name) ?? new Set();
         reasons.add(r.reason);
         refusedByName.set(r.name, reasons);
      }
      for (const sourceName of admitted.otherDefinition) {
         // Its own table is missing: the one there is another definition's.
         recordSourceDeclined("missing_table");
         const reasons = [...(refusedByName.get(sourceName) ?? [])];
         // One reason, or none named when the name's sources disagree.
         const reason = reasons.length === 1 ? reasons[0] : undefined;
         logger.info(
            reasons.length === 0
               ? "Serving a source live: its stored table was built from another definition"
               : reason !== undefined && REREAD_REFUSALS.has(reason)
                 ? "Serving a source live: its build plan refused it for what it read of the warehouse, so its stored table is not served until the plan is derived again"
                 : "Serving a source live: its build plan refused it",
            {
               packageName: this.owner.packageName(),
               ...(this.owner.versionId() !== undefined
                  ? { versionId: this.owner.versionId() }
                  : {}),
               sourceName,
               ...(reason !== undefined ? { reason } : {}),
            },
         );
      }
      for (const decline of admitted.declined) {
         recordSourceDeclined(decline.reason);
         this.logDecline(
            `storage\u0000${decline.sourceName}\u0000${decline.reason}`,
            "Refusing a storage serve binding: the source is not eligible to be served from a materialized table",
            {
               packageName: this.owner.packageName(),
               sourceName: decline.sourceName,
               // A generated rollup name means nothing to an operator alone.
               ...(decline.rollup ? { kind: "pre-aggregation rollup" } : {}),
               // The decline's code: its text can name a host's table.
               reason: decline.reason,
            },
         );
      }
      return admitted.bindings;
   }

   /** A binding's kind, read off the current plan (`kindFromPlan`). */
   private bindingKinds(): (b: Binding) => BindingKind {
      const plan = {
         materializeSourceIDs: new Set(Object.keys(this.plan.materializePlans)),
         viewBuildSourceIDs: this.persistedViewBuildIDs(),
      };
      return (b) => kindFromPlan(b, plan);
   }

   /**
    * A declaration's compiled definition, from the package model that holds it
    * as a node of its own (the model that declares or imports it). A model
    * that reaches a source only through a join holds the join, not the
    * declaration, so its served copy finds the declaration here. One function
    * for the package's life: the served-copy context is compared by identity.
    */
   /**
    * A rollup's base, by its name in the model the plan entry came from, as
    * the rollup leg reads the base's zone.
    */
   private baseDeclaration(source: {
      modelPath?: string;
      preaggregate?: { baseSourceName?: string } | null;
   }): unknown {
      const name = source.preaggregate?.baseSourceName;
      const model = source.modelPath
         ? this.owner.models().get(source.modelPath)
         : undefined;
      if (!name || !model) return undefined;
      const map = SourceMap.of(model.getModelDef());
      const id = map.sourceIDOf(name);
      return id === undefined ? undefined : map.node(id)?.def;
   }

   private readonly declarationLookup = (sourceID: string): unknown => {
      for (const model of this.owner.models().values()) {
         const def = SourceMap.of(model.getModelDef()).node(sourceID)?.def;
         if (def) return def;
      }
      return undefined;
   };

   /**
    * The served copy's bindings for the database `#(materialize)` and v1
    * `#@ persist` tables the bound build manifest holds, admitted by the
    * database tier's positive eligibility, keyed by content address.
    */
   private databaseServeBindings(): Binding[] {
      const sources = this.plan.servingPlan()?.sources ?? {};
      const eligible = this.plan.databaseSourceEligibility?.eligibleEntityIds;
      const viewBuilds = this.persistedViewBuildIDs();
      return deriveDatabaseServeBindings({
         entries: this.databaseEntries,
         planSources: sources,
         materializePlans: this.plan.materializePlans,
         eligible: (sourceID) =>
            !!eligible?.has(sources[sourceID]?.sourceEntityId ?? ""),
         persistSchema: (sourceID) =>
            persistStoredColumnsOf(this.declarationLookup(sourceID)),
         notPersist: (sourceID) => viewBuilds.has(sourceID),
      });
   }

   /** Every model's persisted views' generated build sources, by sourceID. */
   private persistedViewBuildIDs(): Set<string> {
      const ids = new Set<string>();
      for (const model of this.owner.models().values()) {
         for (const b of model.persistedViewBuilds() ?? []) {
            ids.add(b.buildSourceID);
         }
      }
      return ids;
   }

   /**
    * Recompute the snapshot and, when its bindings changed (or for models a
    * reload just installed), hand every model its served copy's context and
    * have it compile its served copy over the snapshot once any commit in
    * flight is done, so a copy that does not compile is a package warning
    * before any query. Never throws.
    * Models read the snapshot itself per query, through their policy
    * ({@link wireServingResolvers}).
    */
   private publish(models?: "installed"): void {
      const { bindings } = this.snapshot();
      if (bindings === this.publishedBindings && !models) return;
      this.publishedBindings = bindings;
      const targets = [...this.owner.models().values()];
      for (const model of targets) this.setServedCopyContextOn(model);
      // Behind any commit in flight, as a lapse is: run now, each copy and
      // its scope facts would be recorded over the snapshot from before that
      // commit's bind (`servedSnapshot`), and could land after the commit's.
      const run = this.commitChain.then(async () => {
         if (this.disposed) return;
         await this.inCapabilityRound((round) =>
            Promise.all(targets.map((model) => model.prepareServedCopy(round))),
         );
      });
      this.commitChain = run.catch(() => undefined);
      this.bindTypeFindings(bindings);
      this.scheduleLapse();
   }

   /**
    * Read the bound tables' type findings once per publish, counting and
    * logging each table's mismatched columns there, as a model's own are.
    */
   private bindTypeFindings(bindings: readonly Binding[]): void {
      this.boundTypeFindings = boundTableTypeFindings(
         bindings,
         this.plan.buildPlan,
         {
            materializePlans: this.plan.materializePlans,
            queryTimezone: (sourceID, source) =>
               queryTimezoneOf(
                  source.preaggregate
                     ? this.baseDeclaration(source)
                     : this.declarationLookup(sourceID),
               ),
         },
      );
      for (const finding of this.boundTypeFindings) {
         for (const m of finding.mismatches) {
            recordStoredColumnTypeMismatch("serve", m.declaredType);
         }
         logger.warn(
            "Stored column types do not match the declared Malloy types",
            {
               code: STORED_COLUMN_TYPE_MISMATCH_CODE,
               packageName: this.owner.packageName(),
               sourceName: finding.subject,
               kind: finding.binding.kind,
               columns: finding.mismatches,
            },
         );
      }
   }

   /**
    * Hand every loaded model the package directory, connections and plans its
    * served copy, rollup and persisted-view legs compile with, before any
    * binding exists. A database rollup is read through the build manifest,
    * which a bind sets without pushing bindings, so its leg needs this from
    * load.
    */
   pushServedCopyContextToModels(): void {
      for (const model of this.owner.models().values()) {
         this.setServedCopyContextOn(model);
      }
   }

   /**
    * Start reading how every loaded model's sources compare strings, to
    * record with each model's runtime: read admission only looks it up, and
    * waits a bounded time for a read still running, so a query over a table
    * bound later never judges it unread. Load does not wait for it (a warehouse catalog
    * read must not hold a load). Every commit that serves a table reads it
    * again. Never throws.
    */
   async recordStringCapabilitiesAtLoad(): Promise<void> {
      await this.readCapabilities([...this.owner.models().values()]);
      await this.capabilitiesRead();
   }

   /**
    * Read every model's string capabilities in one round, so the models
    * share each connection's session and a statement two of them send
    * reaches the database once. Never throws.
    */
   private async readCapabilities(models: readonly Model[]): Promise<void> {
      await this.inCapabilityRound((round) =>
         Promise.all(
            models.map((model) => model.refreshStringCapabilities(round)),
         ),
      );
   }

   /**
    * Run `reads` in one {@link CapabilityReadRound}, stopped if the package
    * is released first, and log what failed in it.
    */
   private async inCapabilityRound(
      reads: (round: CapabilityReadRound) => Promise<unknown>,
   ): Promise<void> {
      if (this.disposed) return;
      const round = new CapabilityReadRound();
      this.capabilityRounds.add(round);
      try {
         await reads(round);
      } finally {
         this.capabilityRounds.delete(round);
         for (const failures of round.end()) {
            logger.warn(
               "Could not read how some sources compare strings; comparisons over them answer live",
               { packageName: this.owner.packageName(), ...failures },
            );
         }
      }
   }

   /**
    * How the source of the upstream `sourceID` compares its strings live, by
    * field name, as the last read of the model of the file that declares it
    * recorded it, or `unread`. Only that model: another file may declare a
    * source of the same name over other columns. Waits for a read still
    * running only as long as `stringCapabilitiesOf` bounds it. What a plan
    * judges a `storage=` build over that upstream's unbound table by.
    */
   async upstreamStringCapability(
      sourceID: string,
   ): Promise<UpstreamStringCapability> {
      const split = splitSourceID(sourceID);
      if (!split) return "unread";
      let declaring: string;
      try {
         declaring = path.resolve(fileURLToPath(split.url));
      } catch {
         return "unread";
      }
      const root = this.owner.packagePath();
      const model = [...this.owner.models()].find(
         ([modelPath]) => path.resolve(root, modelPath) === declaring,
      )?.[1];
      if (!model) return "unread";
      const recorded = await stringCapabilitiesOf(
         model.stringCapabilityRuntime(),
      );
      const source = recorded?.sources.get(split.name);
      if (!source) return "unread";
      const fields = new Map<string, Collation>();
      // A joined field's path holds a separator; a stored column is named by
      // its source's own field.
      for (const [key, field] of source.fields) {
         if (!key.includes("\u0000")) fields.set(key, field.collation);
      }
      return { fields };
   }

   /** A capability read landed: see {@link replanOnCapabilityChange}. */
   private capabilitiesRead(): Promise<void> {
      const check = this.capabilityChecks.then(() =>
         this.replanOnCapabilityChange(),
      );
      this.capabilityChecks = check.catch(() => undefined);
      return check.catch((err) => {
         recordRebind("capability", "failure");
         logger.warn(
            "Could not re-derive the build plan after reading how its sources compare strings",
            {
               packageName: this.owner.packageName(),
               code: errorCodeOf(err),
            },
         );
      });
   }

   /**
    * Derive the plan again when it judged an unbound upstream's compared
    * strings by a capability that now reads otherwise, or whose table is
    * bound now (its contract judges them instead), so a refusal for a read
    * that had not landed never sticks. Never loops: the plan derived again
    * records what it judged by, so the next read finds it unchanged unless
    * the warehouse or a bind moved it.
    */
   private async replanOnCapabilityChange(): Promise<void> {
      const judged = this.plan.stringCapabilityReads;
      for (const [key, before] of Object.entries(judged)) {
         if (this.disposed) return;
         const { sourceID, destination } = stringCapabilityKeyParts(key);
         const now = this.boundStorageContract(sourceID, destination)
            ? capabilityFingerprint("bound")
            : capabilityFingerprint(
                 await this.upstreamStringCapability(sourceID),
              );
         if (now === before) continue;
         // A derivation since this check began read its own.
         if (this.disposed || this.plan.stringCapabilityReads !== judged) {
            return;
         }
         this.plan.markStale();
         await this.plan.refresh(async () => undefined);
         recordRebind("capability", "success");
         return;
      }
   }

   private setServedCopyContextOn(model: Model): void {
      model.setStringCapabilityReader(readStringCapabilitiesLogged);
      model.setScopeFactsRecorder(recordScopeFacts);
      model.setServedCopyContext(
         this.owner.packagePath(),
         this.owner.malloyConfig(),
         this.plan.materializePlans,
         this.declarationLookup,
      );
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
      for (const binding of this.storageBindings) {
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
         bound: { database: this.databaseEntries ?? {}, storage },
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

   /**
    * The `lateRows` the bound manifest entries report (database and
    * `storage=`), by content address: what the warning names, and what an
    * incremental delta carries until a rebuild.
    */
   boundLateRows(): ReadonlyMap<string, LateRows> {
      const bound = new Map(this.storageLateRows);
      for (const [id, entry] of Object.entries(this.databaseEntries ?? {})) {
         if (entry.lateRows) bound.set(id, entry.lateRows);
      }
      return bound;
   }

   /** See incremental_upstream.ts, `boundParentReads`. */
   boundParentReads(): ReadonlyMap<string, readonly LedgerParent[]> {
      return boundParentReads([
         ...Object.entries(this.storageEntries),
         ...Object.entries(this.databaseEntries ?? {}),
      ]);
   }

   /** See host.ts, `boundIncrementalEntries`. */
   boundIncrementalEntries(): ReadonlyMap<
      string,
      Pick<ManifestEntry, "builtAt" | "ledger">
   > {
      return incrementalEntriesOf([
         ...Object.entries(this.storageEntries),
         ...Object.entries(this.databaseEntries ?? {}),
      ]);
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
         this.boundLateRows(),
      );
   }

   repeatedJoinOneKeyWarnings(): ApiPackageWarning[] {
      return warnings.repeatedJoinOneKeyWarnings(
         this.plan.buildPlan,
         this.databaseEntries,
         this.storageBindings,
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
         this.boundTypeFindings,
      );
   }

   /**
    * What a bound database table's source declares now, by its content
    * address: its build source's declared columns and connection, which the
    * bind holds the table's contract to (`declared_moved`).
    */
   private driftDeclaration(
      sourceEntityId: string,
   ): DriftDeclaration | undefined {
      const found = Object.entries(this.plan.buildPlan?.sources ?? {}).find(
         ([, s]) => s.sourceEntityId === sourceEntityId,
      );
      if (!found) return undefined;
      const [, source] = found;
      return {
         columns: source.columns ?? [],
         connectionName: source.connectionName,
      };
   }

   /**
    * A warning per bound table the bind could not read, while it is unread
    * (`database-table-unread`; `storage-table-unread` for a `storage=` one).
    */
   databaseTableUnreadWarnings(): ApiPackageWarning[] {
      return warnings.databaseTableUnreadWarnings(
         this.knownUnread().map((u) => {
            const stored = this.storageEntries[u.sourceEntityId];
            return stored?.storageDestinationName
               ? {
                    ...u,
                    tableName: stored.physicalTableName,
                    destinationName: stored.storageDestinationName,
                 }
               : {
                    ...u,
                    ...tableNameOf(
                       this.databaseEntries?.[u.sourceEntityId]?.tableName,
                    ),
                 };
         }),
         this.plan.servingPlan() ?? this.plan.buildPlan,
         this.unreadRetry !== undefined,
         this.storageRetry !== undefined,
      );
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

/**
 * `entries`, each at one of `ids` without the key checks its contract
 * records as passed ({@link contractWithoutPassedKeys}); `entries` itself
 * when none had one.
 */
function withoutPassedKeysAt<E extends { contract?: unknown }>(
   entries: Readonly<Record<string, E>>,
   ids: ReadonlySet<string>,
): Readonly<Record<string, E>> {
   let out: Record<string, E> | undefined;
   for (const id of ids) {
      const entry = entries[id];
      if (entry?.contract === undefined) continue;
      const contract = contractWithoutPassedKeys(entry.contract);
      if (contract === entry.contract) continue;
      out ??= { ...entries };
      out[id] = { ...entry, contract };
   }
   return out ?? entries;
}

/**
 * The one warning a bind logs for each BigQuery catalog read that could not
 * prove how a model's strings compare: a query comparing them over a stored
 * table then declines it and answers live (`served_copy`, "a query that
 * reads a string under a collation"). Names where the read looked
 * (connection, project, location, dataset, table) and a bounded reason,
 * never a driver's text.
 */
function logStringCapabilityUnread(unread: CapabilityUnread): void {
   logger.warn(
      "BigQuery catalog read did not prove how a model's strings compare; a query comparing them over a stored table answers live",
      {
         connectionName: unread.connectionName,
         reason: unread.reason,
         ...(unread.project !== undefined ? { project: unread.project } : {}),
         ...(unread.location !== undefined
            ? { location: unread.location }
            : {}),
         ...(unread.dataset !== undefined ? { dataset: unread.dataset } : {}),
         ...(unread.table !== undefined ? { table: unread.table } : {}),
         ...(unread.tableType !== undefined
            ? { tableType: unread.tableType }
            : {}),
      },
   );
}

/** {@link refreshStringCapabilities}, logging each unproved BigQuery read. */
const readStringCapabilitiesLogged: typeof refreshStringCapabilities = (
   runtime,
   args,
) =>
   refreshStringCapabilities(runtime, {
      ...args,
      onUnread: logStringCapabilityUnread,
   });
