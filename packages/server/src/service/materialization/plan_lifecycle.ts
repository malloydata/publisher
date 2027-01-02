// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One package version's build plan over its life: taken from the load worker,
 * marked stale by a
 * connection edit, re-derived, and waited on by readers that must not see a
 * pre-edit plan. Holds the plan and everything compiled beside it
 * (eligibility, rollups kept past a gate, compiler keys, annotation findings),
 * as one immutable {@link PlanState} replaced on every transition.
 *
 * Effects: logs, and the plan-compute and eligibility metrics.
 */

import type { PackageAnnotationFinding } from "../core/annotations/annotation_reader";
import { components } from "../../api";
import { errorCodeOf } from "../../error_code";
import { BuildPlanRefreshingError } from "../../errors";
import { logger } from "../../logger";
import {
   recordBuildPlanComputeDuration,
   recordBuildPlanComputeFailed,
} from "../../materialization_metrics";
import type { LoadPackageOutcome } from "../package/load/package_load_pool";
import { redactSecrets } from "../../redaction";
import { errMessage } from "../../utils";
import { withheldFatalMessage } from "../../duckdb_fatal";
import type { BuildPlanPackage } from "./domain/plan_input";
import type {
   AsOfBuildSource,
   DatabaseSourceEligibility,
   PackagePlan,
   PersistedQueryName,
   PersistedViewName,
   RefusalNotices,
   RefusedRollup,
} from "./domain/package_plan";
import { withheldKeysOf } from "./plan/addressing";
import {
   recordEligibilityRefusals,
   recordOmissions,
   reportPlanDiagnostics,
} from "./run/run_telemetry";
import { observeUnreturnedPlanFindings } from "./domain/unreturned_plan_findings";
import type { PlanDiagnostic } from "./domain/plan_diagnostic";
import {
   incrementalPolicySourcesOf,
   loadGateText,
} from "./plan/load_gate_text";
import type { IncrementalPolicySource } from "./plan/incremental_policy";
import type { MaterializePlan } from "./domain/table_plans";
import type { IncrementalDeclaration } from "./domain/incremental";
import type { BuildPlan } from "./domain/types";
import type { TargetContainer } from "./domain/target_containers";
import type { UpstreamSchemaReadings } from "./domain/upstream_schemas";
import type { PlannedExtract } from "./domain/extract_generation";
import { ExtractPlanState } from "./extract_plan_state";
import { withExtractPlan } from "./plan/extract_plan";
import {
   noFreshnessFacts,
   type FreshnessFacts,
} from "./domain/freshness_facts";
import { withStoredUpstreams } from "../extracts/extract_stored_upstreams";

// A worker load that failed or timed out never returns its plan; the
// findings it sent as it collected them are logged here, as a returned
// plan's are.
observeUnreturnedPlanFindings((diagnostics, packageName) =>
   reportPlanDiagnostics(diagnostics, packageName),
);

type ApiPackage = components["schemas"]["Package"];

/**
 * How long a reader of the build plan waits for a re-derivation after a
 * connection change before it answers 503 with Retry-After instead. Long
 * enough for an ordinary package's recompile, short enough that a caller's
 * own timeout never fires first.
 */
export const BUILD_PLAN_REFRESH_WAIT_MS = 10_000;

/** What a {@link PlanLifecycle} reads of the package that holds it. */
interface PlanLifecycleOwner {
   packageName(): string;
   versionId(): string | undefined;
   metadata(): ApiPackage;
   buildPlanPackage: BuildPlanPackage;
}

/**
 * One derived plan, as the lifecycle holds it: the package plan's parts that
 * serving, the verdicts, the warnings and the load gate read, and the
 * incremental gate's inputs resolved beside them.
 */
interface PlanRecord {
   plan: BuildPlan | null;
   materializePlans: Record<string, MaterializePlan>;
   rollupsKeepingGates: ReadonlySet<string>;
   refusedRollups: Record<string, RefusedRollup>;
   refusalNotices: RefusalNotices;
   /** See PackagePlan.neverLiveUnknown. */
   neverLiveUnknown: ReadonlySet<string>;
   /** See PackagePlan.misreading. */
   misreading: ReadonlySet<string>;
   compilerKeys: Record<string, string>;
   annotationFindings: PackageAnnotationFinding[];
   /**
    * Keyed by sourceEntityId. Undefined: NOT KNOWN, refused like "nothing is
    * eligible".
    */
   databaseSourceEligibility: DatabaseSourceEligibility | undefined;
   incrementalPolicySources: IncrementalPolicySource[];
   incrementalDeclarations: Record<string, IncrementalDeclaration>;
   persistedViews: Record<string, PersistedViewName>;
   persistedQueries: Record<string, PersistedQueryName>;
   /**
    * Every connection a persist source builds on, the skipped and refused
    * sources' included.
    */
   buildConnectionNames: ReadonlySet<string>;
   /** See PackagePlan.asOfBuild. */
   asOfBuild: Readonly<Record<string, AsOfBuildSource>>;
   /** See PackagePlan.upstreamSchemas. */
   upstreamSchemas: UpstreamSchemaReadings;
   /** See PackagePlan.missingContainers. */
   missingContainers: Readonly<Record<string, TargetContainer>>;
   /** See PackagePlan.connectionDigests: the connections the plan resolved. */
   connectionDigests: Readonly<Record<string, string>>;
   /**
    * Each planned rollup's base, by the rollup's sourceID; null when the
    * compiler named none. Read by the plan's `indexes`.
    */
   rollupBases: Readonly<Record<string, string | null>>;
   /**
    * The keys withheld because sources on two connections share them
    * (`withheldKeysOf`): no manifest handed to Malloy holds one.
    */
   withheldKeys: ReadonlySet<string>;
   /** See PackagePlan.sourceBases. */
   sourceBases: PackagePlan["sourceBases"];
   /** See PackagePlan.heldRollups. */
   heldRollups: PackagePlan["heldRollups"];
   /** See PackagePlan.unplanned. */
   unplanned?: PackagePlan["unplanned"];
   /** See PackagePlan.freshnessFacts. */
   freshnessFacts: FreshnessFacts;
   /**
    * The addresses taken out of serving because an edit moved their
    * connection ({@link withoutConnections}); empty on a derived plan.
    */
   unboundAddresses: ReadonlySet<string>;
}

/** A record holding nothing: no plan, eligibility unknown. */
const EMPTY_RECORD: PlanRecord = {
   plan: null,
   materializePlans: {},
   rollupsKeepingGates: new Set(),
   refusedRollups: {},
   refusalNotices: {},
   neverLiveUnknown: new Set(),
   misreading: new Set(),
   compilerKeys: {},
   annotationFindings: [],
   databaseSourceEligibility: undefined,
   incrementalPolicySources: [],
   incrementalDeclarations: {},
   persistedViews: {},
   persistedQueries: {},
   buildConnectionNames: new Set(),
   asOfBuild: {},
   upstreamSchemas: {},
   missingContainers: {},
   connectionDigests: {},
   rollupBases: {},
   withheldKeys: new Set(),
   sourceBases: {},
   heldRollups: {},
   freshnessFacts: noFreshnessFacts(),
   unboundAddresses: new Set(),
};

/**
 * The lifecycle's plan, replaced as one value on every transition.
 *
 * A connection edit that moves stored-table addresses unbinds the tables on
 * that connection at once, whatever becomes of the re-derivation: `serving`
 * is the record in force less those addresses until a plan derived after the
 * edit replaces it.
 *
 * The rule for what a failure keeps:
 *  - A failed load keeps nothing: no plan, its eligibility unknown, which
 *    refuses every stored read until a plan is derived.
 *  - A failed re-derivation keeps the last good record, whole, as `serving`,
 *    its database eligibility less every address a source on an edited
 *    connection builds: that table was built through the connection as it
 *    was. A host's rebind matches against it. Nothing VALIDATES against it
 *    (`current` is null), so no route or run reads the pre-edit plan as the
 *    plan; the warnings and serve verdicts that start from `buildPlan` read
 *    nothing of it either, as stored reads are refused during the outage.
 *    The record is kept whole rather than trimmed to what a rebind reads, so
 *    every transition replaces one value.
 */
interface PlanState {
   /** The plan derived last; null before any load, and after a failure. */
   current: PlanRecord | null;
   /** The last plan derived, kept across failures for {@link serving}. */
   lastGood: PlanRecord | null;
   /**
    * What serving reads: `current`, or the kept record while it is null,
    * less what a connection edit since it was derived unbound.
    */
   serving: PlanRecord | null;
   /** The last derivation failed. */
   failed: boolean;
}

/** `plan` with why each source is refused redacted: a plan that was saved holds it as the compile gave it. */
function withRefusalsRedacted<P extends BuildPlan | null>(plan: P): P {
   if (!plan?.refusedSources) return plan;
   return {
      ...plan,
      refusedSources: Object.fromEntries(
         Object.entries(plan.refusedSources).map(([id, refused]) => [
            id,
            { ...refused, message: redactSecrets(refused.message) },
         ]),
      ),
   };
}

export class PlanLifecycle {
   private state: PlanState = {
      current: null,
      lastGood: null,
      serving: null,
      failed: false,
   };
   /**
    * Connections edited since the plan was last derived, whose database
    * tables a failed re-derivation's serving record leaves out, each with the
    * {@link staleSeq} of its last edit.
    */
   private readonly connectionsChangedSinceDerived = new Map<string, number>();
   /**
    * Those of them whose edit moved their tables' addresses: unbound from
    * the edit on, not only once a re-derivation fails.
    */
   private readonly connectionsMovedSinceDerived = new Map<string, number>();
   /** Bumped by each edit that unbinds a table (see {@link unboundSince}). */
   private unbindSeq = 0;
   /** The {@link unbindSeq} each address was last unbound at. */
   private readonly lastUnbound = new Map<string, number>();
   /** Why the last derivation failed; undefined once a derived plan is in force. */
   private lastFailure: string | undefined;
   /**
    * Set when a connection edit makes the plan stale, and resolved once a
    * re-derivation started after the latest edit has finished.
    */
   private stale: { promise: Promise<void>; resolve: () => void } | undefined;
   /** Bumped by each {@link markStale}, so a refresh knows if it is the latest. */
   private staleSeq = 0;
   /** The re-derivation in flight, so refreshes run one at a time. */
   private refreshChain: Promise<boolean> = Promise.resolve(true);
   /** Bumped as each derivation starts (a load's or a refresh's). */
   private derivationsStarted = 0;
   /**
    * The derivation whose plan is in force, by when it started: a refresh
    * installed after a later one finished (it waited for a lock) would put
    * back an older plan, so it is dropped instead.
    */
   private derivationInForce = 0;
   /**
    * The package's extracts, as their binding plans them after each load:
    * the other half of the one plan, which {@link servedBuildPlan} joins to
    * the persist plan. Kept apart from the derived record, since a
    * re-derivation of the persist plan does not plan them again.
    */
   private readonly extracts: ExtractPlanState;

   constructor(
      private readonly owner: PlanLifecycleOwner,
      /**
       * Called after every refresh, derived or not, and when a connection
       * edit unbinds: the plan decides what serves.
       */
      private readonly onRefreshed: () => void,
   ) {
      this.extracts = new ExtractPlanState(
         () => owner.packageName(),
         (error) =>
            logger.warn("Could not plan the package's extracts", {
               packageName: owner.packageName(),
               code: errorCodeOf(error),
            }),
      );
   }

   /**
    * The extracts the package declares (`PlannedExtract`), as its load
    * planned them, each joined to its stored upstreams from the build plan
    * in force: an extract waits for them, and is refused when the plan
    * refused one (extract_stored_upstreams.ts). While that planning outlasts
    * its bound, a BuildPlanRefreshingError (extract_plan_state.ts).
    */
   get extractPlan(): readonly PlannedExtract[] {
      return this.joinedExtracts(this.extracts.current());
   }

   /** {@link extractPlan} as the last planning that ended made it, or undefined. */
   get lastExtractPlan(): readonly PlannedExtract[] | undefined {
      const last = this.extracts.last;
      return last && this.joinedExtracts(last);
   }

   /** `planned` joined to its stored upstreams, from the build plan in force. */
   joinedExtracts(
      planned: readonly PlannedExtract[],
   ): readonly PlannedExtract[] {
      const buildPlan = this.buildPlan;
      // The author names of the plan's records, by sourceID: an upstream is
      // found by its record, never by parsing a name.
      const persistedViews = this.persistedViews;
      const refusedRollups = this.refusedRollups;
      const { misreading } = this.serving();
      const memo = this.storedUpstreamsMemo;
      if (
         memo?.planned === planned &&
         memo.buildPlan === buildPlan &&
         memo.persistedViews === persistedViews &&
         memo.refusedRollups === refusedRollups &&
         memo.misreading === misreading
      ) {
         return memo.joined;
      }
      const joined = withStoredUpstreams(planned, buildPlan, {
         persistedViews,
         refusedRollups,
         misreading,
      });
      this.storedUpstreamsMemo = {
         planned,
         buildPlan,
         persistedViews,
         refusedRollups,
         misreading,
         joined,
      };
      return joined;
   }

   private storedUpstreamsMemo:
      | {
           planned: readonly PlannedExtract[];
           buildPlan: BuildPlan | null;
           persistedViews: Record<string, PersistedViewName>;
           refusedRollups: Record<string, RefusedRollup>;
           misreading: ReadonlySet<string>;
           joined: readonly PlannedExtract[];
        }
      | undefined;

   /** Plan the package's extracts again with `plan` (extract_plan_state.ts). */
   refreshExtractPlan(
      plan: () => Promise<readonly PlannedExtract[]>,
      landed?: () => void,
   ): Promise<void> {
      return this.extracts.refresh(plan, landed);
   }

   /** Whether the last planning outran its wait and goes on. */
   get isExtractPlanPending(): boolean {
      return this.extracts.isPending;
   }

   /** Whether the last planning landed and left nothing open. */
   get isExtractPlanDecided(): boolean {
      return this.extracts.isDecided;
   }

   /** Whether the first planning failed, so none is in force. */
   get extractPlanFailed(): boolean {
      return this.extracts.failedFirst;
   }

   /** Plan the undecided ones again before a run (extract_plan_state.ts). */
   settleExtracts(
      plan: () => Promise<readonly PlannedExtract[]>,
      landed: () => Promise<void>,
   ): Promise<void> {
      return this.extracts.settle(plan, landed);
   }

   /** Plan them again in the background, where one is undecided or the last planning failed (extract_plan_state.ts). */
   replanExtracts(
      isUndecided: boolean,
      plan: () => Promise<readonly PlannedExtract[]>,
      landed: () => Promise<void>,
   ): void {
      if (isUndecided || this.extracts.lastFailed) {
         this.extracts.again(plan, landed);
      }
   }

   /**
    * `persist`, the persist plan as served, with the package's extracts
    * joined: the same object while neither changes, so what is rendered
    * against it is kept with it.
    */
   servedBuildPlan(persist: BuildPlan): BuildPlan {
      const extracts = this.extractPlan;
      const memo = this.servedMemo;
      if (memo?.persist === persist && memo.extracts === extracts) {
         return memo.served;
      }
      const served = withExtractPlan(persist, extracts);
      this.servedMemo = { persist, extracts, served };
      return served;
   }

   private servedMemo:
      | {
           persist: BuildPlan;
           extracts: readonly PlannedExtract[];
           served: BuildPlan;
        }
      | undefined;

   /**
    * The persist build plan, computed once at load from the unbound models, so
    * it is stable per (package version, connection config). Null when the
    * package declares no persist source, or the plan could not be derived.
    */
   get buildPlan(): BuildPlan | null {
      return this.state.current?.plan ?? null;
   }
   /** The build plan could not be derived (see {@link load}). */
   get failed(): boolean {
      return this.state.failed;
   }
   /**
    * The plan's generated `#(materialize)` build sources, by sourceID, pushed
    * to each model's served copy with the bindings.
    */
   get materializePlans(): Record<string, MaterializePlan> {
      return this.serving().materializePlans;
   }
   /** Rollups over a gated base whose gates are grafted at read. */
   get rollupsKeepingGates(): ReadonlySet<string> {
      return this.serving().rollupsKeepingGates;
   }
   /** See PackagePlan.sourceBases. */
   get sourceBases(): PackagePlan["sourceBases"] {
      return this.serving().sourceBases;
   }

   /** See PackagePlan.heldRollups. */
   get heldRollups(): PackagePlan["heldRollups"] {
      return this.serving().heldRollups;
   }

   /** See PackagePlan.unplanned. */
   get unplanned(): PackagePlan["unplanned"] {
      return this.serving().unplanned;
   }

   /** The base and grain of each refused rollup, by its sourceID. */
   get refusedRollups(): Record<string, RefusedRollup> {
      return this.serving().refusedRollups;
   }
   get refusalNotices(): RefusalNotices {
      return this.serving().refusalNotices;
   }
   /** See PackagePlan.neverLiveUnknown. */
   get neverLiveUnknown(): ReadonlySet<string> {
      return this.serving().neverLiveUnknown;
   }
   /** See PackagePlan.compilerKeys. */
   get compilerKeys(): Record<string, string> {
      return this.serving().compilerKeys;
   }
   /** See PackagePlan.connectionDigests. */
   get connectionDigests(): Readonly<Record<string, string>> {
      return this.serving().connectionDigests;
   }
   /** Each planned rollup's base, by its sourceID (see PlanRecord). */
   get rollupBases(): Readonly<Record<string, string | null>> {
      return this.serving().rollupBases;
   }
   /** See PlanRecord.withheldKeys. */
   get withheldKeys(): ReadonlySet<string> {
      return this.serving().withheldKeys;
   }
   get annotationFindings(): PackageAnnotationFinding[] {
      return this.serving().annotationFindings;
   }
   /**
    * Which sources may be served from a database table, decided at compile
    * where the compiled sources exist, keyed by sourceEntityId. `undefined`
    * means NOT KNOWN (the plan compute failed) and is refused like "nothing
    * is eligible": an unknown answer must not read as consent.
    */
   get databaseSourceEligibility(): DatabaseSourceEligibility | undefined {
      return this.serving().databaseSourceEligibility;
   }
   /**
    * Incremental-refresh gate inputs, resolved at compile because the rules
    * read the compiled schema, which the wire plan lacks. Empty when the plan
    * compute failed; safe, as the build only dispatches a delta it can read.
    */
   get incrementalPolicySources(): IncrementalPolicySource[] {
      return this.serving().incrementalPolicySources;
   }
   get incrementalDeclarations(): Record<string, IncrementalDeclaration> {
      return this.serving().incrementalDeclarations;
   }
   get persistedViews(): Record<string, PersistedViewName> {
      return this.serving().persistedViews;
   }
   get persistedQueries(): Record<string, PersistedQueryName> {
      return this.serving().persistedQueries;
   }
   /** What the freshness checks read beside the plan (plan/freshness_facts.ts). */
   get freshnessFacts(): FreshnessFacts {
      return this.serving().freshnessFacts;
   }
   /**
    * The readings of the tables the plan's sources read, as its load read
    * them (PackagePlan.upstreamSchemas): a run reuses them, so it addresses
    * each source as the load did.
    */
   get upstreamSchemas(): UpstreamSchemaReadings {
      return this.serving().upstreamSchemas;
   }
   /** See PackagePlan.asOfBuild. */
   get asOfBuild(): Readonly<Record<string, AsOfBuildSource>> {
      return this.serving().asOfBuild;
   }

   /** The addresses a connection edit took out of serving (see PlanRecord). */
   get unboundAddresses(): ReadonlySet<string> {
      return this.serving().unboundAddresses;
   }

   /**
    * A check, for a snapshot made now, of whether a connection edit has
    * unbound any of `addresses` since: a query pinned before the edit may
    * have read them through the connection as it is after it.
    */
   unboundSince(): (addresses: Iterable<string>) => boolean {
      const made = this.unbindSeq;
      return (addresses) => {
         if (this.unbindSeq === made) return false;
         for (const address of addresses) {
            if ((this.lastUnbound.get(address) ?? 0) > made) return true;
         }
         return false;
      };
   }

   // Test seams, and `Package`'s own setters for a spec that isolates a
   // filter: each replaces the record in force with one changed field.
   set buildPlan(plan: BuildPlan | null) {
      this.patch({ plan });
   }
   set materializePlans(materializePlans: Record<string, MaterializePlan>) {
      this.patch({ materializePlans });
   }
   set buildConnectionNames(buildConnectionNames: ReadonlySet<string>) {
      this.patch({ buildConnectionNames });
   }
   set refusedRollups(refusedRollups: Record<string, RefusedRollup>) {
      this.patch({ refusedRollups });
   }
   set annotationFindings(annotationFindings: PackageAnnotationFinding[]) {
      this.patch({ annotationFindings });
   }
   set databaseSourceEligibility(
      databaseSourceEligibility: DatabaseSourceEligibility | undefined,
   ) {
      this.patch({ databaseSourceEligibility });
   }

   /** The plan bindings are matched against: the current one, else the last good one. */
   servingPlan(): BuildPlan | null {
      return this.state.serving?.plan ?? null;
   }

   /**
    * Apply the persist build plan, derived from the unbound models so it
    * reflects the canonical build. `workerPlan` is the load worker's: absent, the
    * load failed to plan, and nothing derives it here. Best-effort: a failure is
    * logged and the package serves without a plan, its eligibility unknown, which
    * refuses every serve binding until a load succeeds.
    *
    * Returns how long it took, or undefined when it failed.
    */
   async load(
      workerPlan: LoadPackageOutcome["buildPlan"],
   ): Promise<number | undefined> {
      const start = performance.now();
      this.derivationInForce = ++this.derivationsStarted;
      const record = await this.derive(workerPlan);
      if (record) this.lastFailure = undefined;
      this.state = record
         ? { current: record, lastGood: record, serving: record, failed: false }
         : { current: null, lastGood: null, serving: null, failed: true };
      return record ? performance.now() - start : undefined;
   }

   /**
    * Has `plan` in force, which a bind made of what the version's file knows.
    * `failed`: why its stored tables could not be planned, with SQL and names in it.
    * Whoever shows it says what a caller may read.
    */
   adopt(plan: PackagePlan<PackageAnnotationFinding> | null, failed?: string) {
      const record = plan && this.recordOf(plan);
      this.lastFailure = failed;
      this.state = {
         current: record,
         lastGood: record,
         serving: record,
         failed: failed !== undefined,
      };
   }

   /**
    * The record of `workerPlan`, or undefined when it failed or the worker left none. Reports the derivation's
    * refusals, skipped digests and duration, or its failure.
    */
   private async derive(
      workerPlan: LoadPackageOutcome["buildPlan"],
   ): Promise<PlanRecord | undefined> {
      // Nothing on this thread makes a plan that the worker left.
      const derived = workerPlan ?? failedPlan(NO_WORKER_PLAN);
      try {
         // A derivation's refusals and findings are reported once, here,
         // a failed one's included.
         reportDerivedPlan(derived, this.owner.packageName());
         if (!derived.ok) throw new Error(derived.error);
         const record = this.recordOf(derived.packagePlan);
         recordBuildPlanComputeDuration(derived.durationMs);
         return record;
      } catch (err) {
         // Served in the `materialization-plan-rederive-failed` warning and in
         // the one for a plan that could not be derived: a DuckDB INTERNAL or
         // FATAL error's text can quote a value or a server path, so it is
         // recorded as fixed words.
         const message = withheldFatalMessage(err) ?? errMessage(err);
         const modelPath = (derived.ok ? [] : derived.diagnostics).find(
            (d) => d.code === "plan_failed_on_model",
         )?.fields.modelPath;
         this.lastFailure =
            typeof modelPath === "string" &&
            !message.startsWith(`${modelPath}: `)
               ? `${modelPath}: ${message}`
               : message;
         recordBuildPlanComputeFailed();
         logger.warn("Failed to compute build plan", {
            packageName: this.owner.packageName(),
            code: errorCodeOf(err),
         });
         return undefined;
      }
   }

   /** The record a derived package plan leaves in force. */
   private recordOf(
      outcome: PackagePlan<PackageAnnotationFinding>,
   ): PlanRecord {
      return {
         plan: withRefusalsRedacted(outcome.plan),
         materializePlans: outcome.materializePlans,
         rollupsKeepingGates: new Set(outcome.rollupsKeepingGates),
         refusedRollups: outcome.refusedRollups,
         refusalNotices: outcome.refusalNotices,
         neverLiveUnknown: new Set(outcome.neverLiveUnknown),
         misreading: new Set(outcome.misreading),
         compilerKeys: outcome.compilerKeys,
         annotationFindings: outcome.annotationFindings,
         databaseSourceEligibility: outcome.databaseSourceEligibility,
         // A persisted view's plan entry is its generated build source; its
         // findings name the author's view and the source it is declared on.
         incrementalPolicySources: incrementalPolicySourcesOf(
            outcome.plan,
            outcome.incrementalDeclarations,
            outcome.materializePlans,
            outcome.persistedViews,
         ),
         incrementalDeclarations: outcome.incrementalDeclarations,
         persistedViews: outcome.persistedViews,
         persistedQueries: outcome.persistedQueries ?? {},
         buildConnectionNames: new Set(outcome.buildConnectionNames),
         asOfBuild: outcome.asOfBuild ?? {},
         upstreamSchemas: outcome.upstreamSchemas ?? {},
         missingContainers: outcome.missingContainers ?? {},
         connectionDigests: outcome.connectionDigests,
         rollupBases: rollupBasesOf(outcome.tables),
         withheldKeys: withheldKeysOf(outcome.addresses),
         sourceBases: outcome.sourceBases,
         heldRollups: outcome.heldRollups,
         unplanned: outcome.unplanned,
         freshnessFacts: outcome.freshnessFacts ?? noFreshnessFacts(),
         unboundAddresses: new Set(),
      };
   }

   /** What serving reads now: the record in force, or none. */
   private serving(): PlanRecord {
      return this.state.serving ?? EMPTY_RECORD;
   }

   /** Replace the record in force with `change` applied. */
   private patch(change: Partial<PlanRecord>): void {
      const record = {
         ...(this.state.current ?? this.state.serving ?? EMPTY_RECORD),
         ...change,
      };
      this.state = {
         ...this.state,
         current: record,
         lastGood: record,
         serving: record,
      };
   }

   /**
    * Mark the plan stale after a connection edit. Every content address folds
    * in its connection's digest, and the digest reads connection config, so
    * an edit can move the address of every source on it. Until
    * {@link refresh} re-derives it, {@link whenCurrent} holds readers back:
    * the pre-edit plan would hand out old addresses that a run's own compile
    * refuses as "measured under a different definition".
    *
    * `movedConnections` are those whose edit moved the addresses of the
    * tables on them (their host or database, say): the tables bound there
    * were built where the connection no longer points, so they are unbound
    * here, before the edited connection answers a query.
    */
   markStale(
      changedConnections: Iterable<string> = [],
      movedConnections: Iterable<string> = [],
   ): void {
      this.staleSeq++;
      for (const name of changedConnections) {
         this.connectionsChangedSinceDerived.set(name, this.staleSeq);
      }
      const moved = new Set(movedConnections);
      for (const name of moved) {
         this.connectionsChangedSinceDerived.set(name, this.staleSeq);
         this.connectionsMovedSinceDerived.set(name, this.staleSeq);
      }
      if (!this.stale) {
         let resolve!: () => void;
         const promise = new Promise<void>((r) => (resolve = r));
         this.stale = { promise, resolve };
      }
      const { serving } = this.state;
      if (moved.size === 0 || !serving) return;
      this.unbindSeq++;
      for (const address of addressesOn(serving.plan, moved)) {
         this.lastUnbound.set(address, this.unbindSeq);
      }
      const all = new Set(this.connectionsMovedSinceDerived.keys());
      this.state = {
         ...this.state,
         serving: withoutConnections(serving, all, all),
      };
      this.onRefreshed();
   }

   /**
    * Why the last derivation failed, as its error said it (unredacted, but
    * fixed words for a DuckDB INTERNAL or FATAL error); undefined once a
    * derived plan is in force.
    */
   lastDerivationError(): string | undefined {
      return this.lastFailure;
   }

   isStale(): boolean {
      return this.stale !== undefined;
   }

   /**
    * Re-derive the plan if it is stale, with `derive` supplying the outcome
    * (the load worker's; undefined is a failure). Serialized; a refresh that finds the plan
    * current does nothing, so a burst of edits costs one re-derivation. The
    * waiters are released only by a refresh that started after the latest
    * edit. Resolves true when the plan was derived, false when it failed;
    * a failure keeps the last good record for serving ({@link PlanState}).
    * With `keepOnFailure`, a failure leaves the plan in force exactly as it
    * was: a re-derivation nothing invalidated (a run's plan found a refusal
    * the warehouse no longer gives) improves on a plan that still holds, so
    * its failure must not make the package's plan unavailable.
    *
    * A plan a refresh derives is not checked against the string
    * capabilities read on this thread, as a load's is: a connection edit's
    * re-derivation runs in the load worker, which reads none, so it judges
    * every unbound upstream unread until the next bind or load checks it
    * again.
    *
    * With `install`, the outcome is derived in the chain but installed
    * outside it, through `install`, which runs the install under the
    * caller's lock and only if what it derived against is still current,
    * resolving whether it ran it: a connection edit's refresh. Nothing
    * changes when it does not run it, so the plan stays stale for the
    * refresh that supersedes it. The chain is let go before `install` waits,
    * so a refresh started under that lock (a run's re-plan) never waits on
    * one waiting for it.
    */
   async refresh(
      derive: () => Promise<LoadPackageOutcome["buildPlan"]>,
      {
         retryFailed = false,
         isStale,
         keepOnFailure = false,
         install,
      }: {
         retryFailed?: boolean;
         /** Whether the package serves an older model than its files. */
         isStale?: () => boolean;
         keepOnFailure?: boolean;
         install?: (apply: () => void) => Promise<boolean>;
      } = {},
   ): Promise<boolean> {
      const prepared = this.refreshChain.then(() =>
         this.prepareRefresh(derive, { retryFailed, isStale }),
      );
      if (install === undefined) {
         const run = prepared.then((outcome) =>
            "settled" in outcome
               ? outcome.settled
               : this.applyRefresh(outcome, keepOnFailure),
         );
         this.refreshChain = run.catch(() => false);
         return run;
      }
      this.refreshChain = prepared.then(
         () => true,
         () => false,
      );
      const outcome = await prepared;
      if ("settled" in outcome) return outcome.settled;
      let derived = false;
      const ran = await install(() => {
         derived = this.applyRefresh(outcome, keepOnFailure);
      });
      return ran && derived;
   }

   /**
    * A refresh's derivation: the record `derive` gives (or undefined when it
    * failed), with the staleness it started from, or `settled` when there
    * was nothing to derive.
    */
   private async prepareRefresh(
      derive: () => Promise<LoadPackageOutcome["buildPlan"]>,
      {
         retryFailed,
         isStale,
      }: { retryFailed: boolean; isStale?: () => boolean },
   ): Promise<
      | { settled: boolean }
      | {
           record: PlanRecord | undefined;
           seq: number;
           derivation: number;
        }
   > {
      // A retry of a failed re-derivation runs while the plan is
      // unavailable but not stale (readers get 409, not a wait).
      const retrying = retryFailed && this.state.failed;
      if (!this.stale && !retrying) return { settled: !this.state.failed };
      const seq = this.staleSeq;
      const derivation = ++this.derivationsStarted;
      let workerPlan: LoadPackageOutcome["buildPlan"];
      try {
         workerPlan = await derive();
         // The files on disk now carry an invalid annotation, or the
         // package serves an older model than its files: that plan is not
         // this package's, so the re-derivation fails and no run builds it.
         // The freshness checks are not in this text: they read the
         // package's `materialization`, which the worker's plan does not
         // carry, and a package that fails them never loads or publishes
         // (the main-thread load gate and the publish checks refuse it).
         // Files edited since the load to fail them fail its reload too,
         // which leaves the package stale, and `stale` below fails this
         // re-derivation.
         const invalid = workerPlan?.ok
            ? loadGateText(workerPlan.packagePlan, {
                 versionScoped: this.versionOwnsTables(),
              })
            : "";
         const stale = isStale?.() ?? false;
         if (invalid || stale) {
            workerPlan = failedPlan(
               invalid
                  ? "The package's files carry an invalid materialization " +
                       `annotation, which its load refuses:\n${invalid}`
                  : "The package's files changed and its last reload " +
                       "refused them, so it serves an older model; reload " +
                       "it once they are fixed.",
            );
         }
      } catch (err) {
         workerPlan = failedPlan(errMessage(err));
      }
      const record = await this.derive(workerPlan);
      return { record, seq, derivation };
   }

   /**
    * Install what {@link prepareRefresh} derived, unless a derivation that
    * started after it is in force already. Returns whether it was derived.
    */
   private applyRefresh(
      {
         record,
         seq,
         derivation,
      }: {
         record: PlanRecord | undefined;
         seq: number;
         derivation: number;
      },
      keepOnFailure: boolean,
   ): boolean {
      if (derivation < this.derivationInForce) {
         // A later derivation's plan is in force: it read the
         // connections and files at least as they were for this one.
         return !this.state.failed;
      }
      if (
         !record &&
         keepOnFailure &&
         this.connectionsChangedSinceDerived.size === 0
      ) {
         // As it was. A connection edit marked since takes the failure
         // as its own refresh would, below.
      } else if (record) {
         this.derivationInForce = derivation;
         // An edit made after this derivation started is not in it.
         for (const edited of [
            this.connectionsChangedSinceDerived,
            this.connectionsMovedSinceDerived,
         ]) {
            for (const [name, at] of edited) {
               if (at <= seq) edited.delete(name);
            }
         }
         this.lastFailure = undefined;
         const moved = new Set(this.connectionsMovedSinceDerived.keys());
         this.state = {
            current: record,
            lastGood: record,
            serving: withoutConnections(record, moved, moved),
            failed: false,
         };
      } else {
         this.derivationInForce = derivation;
         const { lastGood } = this.state;
         this.state = {
            current: null,
            lastGood,
            serving:
               lastGood &&
               withoutConnections(
                  lastGood,
                  new Set(this.connectionsChangedSinceDerived.keys()),
                  new Set(this.connectionsMovedSinceDerived.keys()),
               ),
            failed: true,
         };
      }
      if (seq === this.staleSeq && this.stale) {
         this.stale.resolve();
         this.stale = undefined;
      }
      this.onRefreshed();
      return record !== undefined;
   }

   /**
    * Resolves once the plan reflects the current connections. Past
    * `timeoutMs` it rejects with BuildPlanRefreshingError, a 503 with
    * Retry-After, rather than hold the caller's request.
    */
   async whenCurrent(
      timeoutMs: number = BUILD_PLAN_REFRESH_WAIT_MS,
   ): Promise<void> {
      const stale = this.stale;
      if (!stale) return;
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
         await Promise.race([
            stale.promise,
            new Promise<never>((_, reject) => {
               timer = setTimeout(
                  () =>
                     reject(
                        new BuildPlanRefreshingError(
                           `The build plan of package ${this.owner.packageName()} is being re-derived after a connection change. Retry shortly.`,
                        ),
                     ),
                  timeoutMs,
               );
            }),
         ]);
      } finally {
         if (timer) clearTimeout(timer);
      }
   }

   /**
    * The connections this package's persist sources build on, so a
    * connection edit re-derives only the packages it can move. Null when the
    * plan is unavailable (unknown, so any edit re-derives it).
    */
   connectionNames(): ReadonlySet<string> | null {
      if (this.state.failed) return null;
      const current = this.state.current ?? EMPTY_RECORD;
      return new Set([
         ...Object.values(current.plan?.sources ?? {}).map(
            (source) => source.connectionName,
         ),
         // Sources the plan skipped (their connection did not resolve) or
         // refused: creating or fixing that connection must re-derive.
         ...current.buildConnectionNames,
      ]);
   }

   /** Whether this package's tables are named per version. */
   versionOwnsTables(): boolean {
      return (
         this.owner.metadata().scope === "version" &&
         this.owner.versionId() !== undefined
      );
   }
}

/** Each rollup table's base, by the rollup's sourceID. */
function rollupBasesOf(
   tables: PackagePlan["tables"],
): Record<string, string | null> {
   const bases: Record<string, string | null> = {};
   for (const [sourceID, table] of Object.entries(tables)) {
      if (table.rollup) {
         bases[sourceID] = table.rollup.baseSourceID ?? null;
      }
   }
   return bases;
}

const NO_WORKER_PLAN = "The load worker made no build plan.";

function failedPlan(
   error: string,
): NonNullable<LoadPackageOutcome["buildPlan"]> {
   return {
      ok: false,
      error,
      durationMs: 0,
      diagnostics: [],
      eligibilityRefused: {},
   };
}

/** The addresses of every table `plan` stores on a connection in `names`. */
function addressesOn(
   plan: BuildPlan | null,
   names: ReadonlySet<string>,
): Set<string> {
   const addresses = new Set<string>();
   if (names.size === 0) return addresses;
   for (const source of Object.values(plan?.sources ?? {})) {
      if (names.has(source.connectionName))
         addresses.add(source.sourceEntityId);
   }
   return addresses;
}

/**
 * `record` with every address a source on a connection in `changed` builds
 * refused a bind: those tables were built through the connection as it was,
 * and would be read through it as it is now. Of those, the ones on a
 * connection in `moved` (some of `changed`) are unbound altogether: it no
 * longer points where they were built.
 */
function withoutConnections(
   record: PlanRecord,
   changed: ReadonlySet<string>,
   moved: ReadonlySet<string>,
): PlanRecord {
   const dropped = addressesOn(record.plan, changed);
   if (dropped.size === 0) return record;
   return {
      ...record,
      unboundAddresses: new Set([
         ...record.unboundAddresses,
         ...addressesOn(record.plan, moved),
      ]),
      databaseSourceEligibility: withoutAddresses(
         record.databaseSourceEligibility,
         dropped,
      ),
   };
}

/**
 * Database eligibility less `dropped`, each refused with a reason, so the
 * bind's log says why they serve live until the plan is re-derived.
 */
function withoutAddresses(
   eligibility: DatabaseSourceEligibility | undefined,
   dropped: ReadonlySet<string>,
): DatabaseSourceEligibility | undefined {
   if (!eligibility) return eligibility;
   const refused = { ...eligibility.refused };
   for (const address of dropped) {
      if (eligibility.eligibleEntityIds.has(address)) {
         refused[address] =
            "its connection changed and the build plan could not be re-derived yet";
      }
   }
   return {
      eligibleEntityIds: new Set(
         [...eligibility.eligibleEntityIds].filter((a) => !dropped.has(a)),
      ),
      refused,
   };
}

/**
 * Report what a derivation found: its eligibility refusals and diagnostics,
 * and a derived plan's omissions. Once per derivation, whichever thread
 * derived it, and whether a load adopts it or refuses the package.
 */
function reportDerivedPlan(
   derived:
      | {
           ok: true;
           packagePlan: PackagePlan<PackageAnnotationFinding>;
           diagnostics: PlanDiagnostic[];
        }
      | Extract<NonNullable<LoadPackageOutcome["buildPlan"]>, { ok: false }>,
   packageName: string,
): void {
   recordEligibilityRefusals(
      derived.ok
         ? derived.packagePlan.eligibilityRefused
         : derived.eligibilityRefused,
   );
   reportPlanDiagnostics(derived.diagnostics, packageName);
   if (derived.ok) recordOmissions(derived.packagePlan.plan);
}
