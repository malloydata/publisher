// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's build plan as plain data (`PackagePlan`): what the planner
 * decided for every declaration, the wire projection, and what serving and
 * the load gate read beside it. It is the one plan shape that crosses the
 * package-load worker, and the one the facade holds; it carries no compiler
 * object, so `structuredClone` leaves it as it was.
 *
 * A run compiles its own view of it (live sources, connections and key
 * checks); nothing here holds one.
 *
 * Pure.
 */

import type { components } from "../../../api";
import type { IncrementalDeclaration } from "./incremental";
import type { MaterializePlan, TablePlan, TableOrigin } from "./table_plans";
import type { BuildPlan } from "./types";
import type { TargetContainer } from "./target_containers";
import type { UpstreamSchemaReadings } from "./upstream_schemas";
import type { FreshnessFacts } from "./freshness_facts";

type RefusedReason = components["schemas"]["RefusedSource"]["reason"];

/**
 * One connection's persist sources in the order they build, from Malloy's
 * `Runtime.getBuildTargets`: every source on every table, the tables a source
 * reads before it. Sources whose SQL does not compile on their own come last;
 * they have no table, and are refused per source like any other.
 *
 * Holds sourceIDs, resolved against a plan's `sources` when walked, so a
 * pre-aggregation companion that reaches an author's persisted source walks
 * the author's own `PersistSource` for it.
 */
export interface SourceBuild {
   connectionName: string;
   /** sourceIDs, dependencies first; the sources of one table are adjacent */
   order: string[];
   /**
    * sourceID -> the sourceIDs on the tables it reads. Sources on one table
    * read none of each other: an extension is its base's table, not a reader
    * of it. An unbuildable source lists none.
    */
   dependsOn: Record<string, string[]>;
}

/**
 * A planned table as plain data: its {@link TablePlan} less the compiled
 * source, its build target and the rollup's over-stored-base compile, which
 * hold the compiler that planned them, and its column origins and definition, which
 * only the planning thread reads.
 */
export type TablePlanData = DistributiveOmit<
   TablePlan,
   "source" | "target" | "overStoredBase" | "columnOrigins" | "definition"
> & {
   /** The planned source's name: the author's, for a `#(materialize)` table. */
   name: string;
   /** The connection the planned source builds on, by name. */
   connectionName: string;
   /**
    * A rollup a run may compile again over its base's stored table, and
    * build from that table when its manifest holds it.
    */
   overStoredBaseCandidate?: true;
};

type DistributiveOmit<T, K extends PropertyKey> = T extends unknown
   ? Omit<T, K>
   : never;

/**
 * Which sources may be served from a DATABASE table, decided where the
 * compiled sources exist: binding a host's manifest skips the recompile, so
 * the serve side cannot decide it again.
 *
 * Keyed by `sourceEntityId`, not name: a database binding carries only the
 * id, and two models may declare same-named sources, so a name key would let
 * one's eligibility authorize the other.
 *
 * Two DIFFERENT sources can share an id (identical SQL, different gates,
 * since the build SQL excludes annotations). Refusal therefore dominates: one
 * refusal retracts the id for good, whatever the iteration order.
 */
export interface DatabaseSourceEligibility {
   /** sourceEntityId of database sources examined and found eligible. */
   eligibleEntityIds: Set<string>;
   /** sourceEntityId -> why it was refused; for the operator-facing log. */
   refused: Record<string, string>;
}

/** What a refused rollup's warning names: its base and its grain. */
export interface RefusedRollup {
   baseSourceName: string;
   grainDimensions: string[];
}

/** What declares that it is never answered live, held by its declaration alone. */
export type RefusingDeclaration =
   | {
        sourceID: string;
        /** The source's name. */
        name: string;
        /**
         * The views, measures and queries over it that it is held for. Absent: it
         * declares `refuse` itself.
         */
        heldFor?: readonly string[];
     }
   | {
        /** The file, in the package, that knows the stored query as `name`. */
        modelPath: string;
        name: string;
     };

/** A declaration of a stored table, as its file writes it. */
export interface StoredDeclaration {
   /** What is held for it: the source, or for a view, a measure or a query the one it is over. */
   one: RefusingDeclaration;
   kind: "source" | "view" | "rollup";
   /** Its own `freshness.fallback`. Absent: the package's default decides. */
   fallback?: string;
   /** The view, the measure or the query. */
   result?: string;
}

/** The model files with a stored table that could not be planned ({@link PackagePlan.unplanned}). */
interface Unplanned {
   /** Each one's path in the package. */
   files: string[];
   /** Those of `files` where a check did not finish, which is done again with no reload. */
   readAgain?: string[];
   /** What they declare `refuse`, and the plan holds nothing of. */
   refusing: RefusingDeclaration[];
}

/** What is known of the stored tables where they could not be planned. */
export interface UnplannedTables {
   failed: string;
   refusing: RefusingDeclaration[];
   /** What every source of the version is written over. */
   sourceBases: PackagePlan["sourceBases"];
}

/** One {@link PackagePlan.sourceBases} entry. */
export interface SourceBase {
   /** Its sourceID. */
   base: string;
   /** `extend`: also a rename, so what is stored of the base holds for the source. */
   by: "extend" | "query";
   /**
    * Its text does not show it, and the compiler alone does, from equal fields. It can be
    * a sibling, so it may hold the source refused and never lets it answer.
    */
   inferred?: true;
}

/** A refused rollup that holds the queries it would have answered ({@link PackagePlan.heldRollups}). */
export interface HeldRollup {
   /**
    * Where it was refused before a table was planned for it: the measure, by its
    * source's sourceID. A query that aggregates it is held. For any other, the cover
    * test of a rollup that is not built picks the queries.
    */
   measure?: { baseSourceID: string; name: string };
}

/**
 * The warning code and subject of each refusal a finding made, by its
 * `refusedSources` key: the record says why, the notice says how the
 * package warning names it.
 */
export type RefusalNotices = Record<
   string,
   {
      code: string;
      subject?: string;
      /** 1-based line its warning names (`<file>:<line>: [code] message`). */
      line?: number;
      /** The mechanism that declared it, from its refusal key. */
      origin?: TableOrigin;
   }
>;

/**
 * A `#@ persist name=` the raw model text holds that its DDL cannot take (not
 * quoted, or not a plain identifier path): one load-gate line, and the unsafe
 * value when there is one, whose own line on the plan the raw line replaces.
 */
export interface PersistNameProblem {
   line: string;
   unsafeValue?: string;
}

/**
 * The load-gate lines each model's own text and annotations make, outside
 * any planned table: misspelled materialization routes, and `#@ persist
 * name=` values the raw text refuses.
 */
export interface ModelGateLines {
   nearMiss: string[];
   nameProblems: PersistNameProblem[];
}

/** A persisted view's generated build source, named as its author wrote it. */
export interface PersistedViewName {
   sourceName: string;
   viewName: string;
   /** `materialize` for a view declared with `#(materialize)`. */
   spelling?: "materialize";
}

/** A persisted named query's generated build source, named as its author wrote it. */
export interface PersistedQueryName {
   queryName: string;
   /** `materialize` for a query declared with `#(materialize)`. */
   spelling?: "materialize";
}

/**
 * A package's build plan as plain data. `Finding` is the planner's
 * annotation finding (`PackageAnnotationFinding`).
 */
export interface PackagePlan<Finding = unknown> {
   /**
    * The wire projection (`deriveBuildPlan` in `plan/`); null when the
    * package declares nothing to build and lost nothing to a failure.
    */
   plan: BuildPlan | null;
   /** The table planned for each planned source, by sourceID. */
   tables: Record<string, TablePlanData>;
   /** Each connection's build order. */
   builds: SourceBuild[];
   connectionDigests: Record<string, string>;
   /** Each connection's configured type, by name (see `CompiledBuildPlan`). */
   connectionTypes: Record<string, string>;
   /** See `CompiledBuildPlan.proxiedConnections`; absent when none. */
   proxiedConnections?: string[];
   /** The connections configured `managed` (see `CompiledBuildPlan`). */
   managedConnections: string[];
   /**
    * Every connection a persist source builds on, including sources the plan
    * skipped (a connection that did not resolve) or refused, so a connection
    * edit that creates or fixes one re-derives the plan.
    */
   buildConnectionNames: string[];
   /** The package names its tables per version (`scope: "version"`). */
   versionScoped: boolean;
   /** What each moved source's address folds in, by sourceID. */
   tableFolds: Record<string, string>;
   /**
    * Each table the plan's sources read with its columns' native types, as
    * this plan's load read them (see `CompiledBuildPlan.upstreamSchemas`):
    * every address folds them in, and a run reuses them so its addresses
    * are its load's. Empty: none read.
    */
   upstreamSchemas: UpstreamSchemaReadings;
   /** Each planned source's content address, or why it has none, by sourceID. */
   addresses: Record<
      string,
      | string
      | { unaddressable: string; code?: string; withheld?: readonly string[] }
   >;
   /**
    * The key Malloy files each table under (its target's `buildId`), by
    * content address, where the two differ.
    */
   compilerKeys: Record<string, string>;
   annotationFindings: Finding[];
   modelGateLines: ModelGateLines;
   /** Each persisted view's build source, by its sourceID. */
   persistedViews: Record<string, PersistedViewName>;
   /** Each persisted named query's build source, by its sourceID. */
   persistedQueries: Record<string, PersistedQueryName>;
   refusalNotices: RefusalNotices;
   /**
    * The refused sources, by sourceID, whose freshness the plan could not
    * resolve, so whether each is never live is not known. Their warnings say
    * so (`PackageWarning.neverLive: null`). Absent: none.
    */
   neverLiveUnknown?: readonly string[];
   /** See `CompiledBuildPlan.sourceBases`. */
   sourceBases: Readonly<Record<string, readonly SourceBase[]>>;
   /** See `CompiledBuildPlan.misreading`. */
   misreading?: readonly string[];
   /** The base and grain of each rollup in `plan.refusedSources`, by sourceID. */
   refusedRollups: Record<string, RefusedRollup>;
   /**
    * Those of `plan.refusedSources` that are rollups over a live source and must not be
    * answered live, by sourceID. One over a stored source is not here: its queries go to
    * that source, whose own fallback decides.
    */
   heldRollups: Record<string, HeldRollup>;
   /**
    * The files that compile and that `plan.omittedSources` and `plan.omittedFiles` left
    * a table of out. Absent: none.
    */
   unplanned?: Unplanned;
   databaseSourceEligibility: DatabaseSourceEligibility;
   /**
    * The rollups over a gated base whose gates are grafted on their variant
    * at read, by sourceID, so the serve verdict does not call them gated out.
    */
   rollupsKeepingGates: string[];
   incrementalDeclarations: Record<string, IncrementalDeclaration>;
   /** The `#(materialize)` plans, by the author's sourceID. */
   materializePlans: Record<string, MaterializePlan>;
   /**
    * The planned tables stored as of their build (`storedAsOfBuild`: a v1
    * `#@ persist` or `#(materialize)` source, persisted view or query whose
    * build reads the current time), by sourceID: each one's name, model and
    * where it reads the clock.
    */
   asOfBuild?: Record<string, AsOfBuildSource>;
   /** See `CompiledBuildPlan.accessReads`. */
   accessReads?: readonly string[];
   /** See `CompiledBuildPlan.missingContainers`. */
   missingContainers?: Readonly<Record<string, TargetContainer>>;
   /**
    * What the freshness checks read beside the plan (plan/freshness_facts.ts).
    * Absent from a plan derived before they were recorded: no check.
    */
   freshnessFacts?: FreshnessFacts;
   /**
    * The declarations this derivation refused for eligibility, counted by
    * reason, for the caller to record: deriving a plan counts nothing.
    */
   eligibilityRefused: EligibilityRefusals;
}

/** A planned table stored as of its build: see {@link PackagePlan.asOfBuild}. */
export interface AsOfBuildSource {
   name: string;
   modelPath?: string;
   /** Where its build reads the current time, in the author's words. */
   reads: string[];
   /** Set on a table declared with `#(materialize)` (a source, view or query), whose warning names it. */
   materialize?: true;
}

/** Eligibility refusals, counted by reason. */
export type EligibilityRefusals = Partial<Record<RefusedReason, number>>;

/** Count one refusal under `reason` in `counts`. */
export function countRefusal(
   counts: EligibilityRefusals,
   reason: RefusedReason,
): void {
   counts[reason] = (counts[reason] ?? 0) + 1;
}

/** No model gate lines. */
export function noModelGateLines(): ModelGateLines {
   return { nearMiss: [], nameProblems: [] };
}
