// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's build plan: one `TablePlan` per planned table, collected model
 * by model, with each source's gate classification and eligibility, and a
 * refusal or omission for each declaration that is not planned.
 *
 * Surface: `collectModelBuildPlan` adds one compiled model's tables to a
 * `BuildPlanParts` (the package-load worker over the models it compiled, and
 * `build_plan_compile.ts` on the main thread), and `mergeBuildPlanParts`
 * joins per-model parts in model order. `deriveBuildPlan` projects the plan
 * into the wire `BuildPlan` (the facade, for REST and the control plane);
 * `derivePackagePlan` projects it into the `PackagePlan`, the plain data that
 * crosses the load worker and the facade holds. `collectIncrementalDeclarations`
 * gives the incremental gate and the run's incremental build each source's
 * resolved declaration. It also re-exports the addressing, plan-layer and
 * eligibility helpers its importers read.
 *
 * Compiles, never runs: on the load worker its connection refuses SQL, and
 * `derivePackagePlan` reads connection digests, never live connections.
 * It imports nothing from `service/model.ts`, so the load worker can run it.
 */

import type { ExtractReaderStoredSource } from "../domain/plan_input";
import { refusalKey, tierOf } from "./refusal_key";
import type { RefusedReason } from "../domain/types";
import { errorCodeOf } from "../../../error_code";
import type { KeyCheckCompiler } from "../domain/key_check";
import {
   exploreOf,
   modelDefIfAny,
   modelDefOf,
   persistSourceOf,
   sourceDefOf,
} from "../../governance/ir/compiled_model";
import type {
   BuildTarget,
   Connection as MalloyConnection,
   Model as MalloyModel,
   ModelDef,
   ModelMaterializer,
   PersistSource,
   Runtime,
   SourceDef,
} from "@malloydata/malloy";
import { Annotations, Manifest } from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { readsTable } from "../domain/table_name";
import { neverLiveField } from "../domain/never_live";
import {
   incrementalPolicyRejections,
   incrementalUnbuildableReason,
} from "./incremental_policy";
import { nearMissGateLines } from "./load_gate_text";
import {
   annotationNearMisses,
   authoredNotes,
} from "../../annotation_near_miss";
import {
   MATERIALIZE_INVALID_CODE,
   MATERIALIZE_NOT_BUILT_CODE,
   PERSIST_INVALID_CODE,
   PERSIST_NOT_BUILT_CODE,
   PERSIST_VIEW_INVALID_CODE,
   ROLLUP_NOT_BUILT_CODE,
   persistAnnotationFindings,
   type PackageAnnotationFinding,
} from "../../annotation_reader";
import { isQueryShaped } from "../domain/query_shaped";
import { declares, tableOwnerOf } from "./declaration";
import {
   persistDeclarationProblems,
   persistNameProblems,
} from "./persist_annotation_validation";
import { isSourceDef } from "@malloydata/malloy";
import { components } from "../../../api";
import { MaterializationEligibilityError } from "../../../errors";
import { reportPlanDiagnostic } from "./plan_diagnostics";
import { errMessage } from "../../../utils";
import {
   createGateClassificationDeps,
   collectEntryPointGates,
   resolveGateShape,
   type GateClassificationDeps,
   type GraftScope,
} from "../../gate_classification";
import { malloyGivenToApi, type MalloyGiven } from "../../given";
import { resolveIncrementalDeclaration } from "./incremental_declaration";
import type { IncrementalDeclaration, PairDelta } from "../domain/incremental";
import { isAuthorizeAttributedToEntryPoint } from "./materialization_eligibility";

import {
   companionOmissions,
   GeneratedFiles,
   type CompanionFailure,
   type SynthesizedRuntimeFactory,
} from "../text/generated_files";
import type { RollupPlan } from "../domain/rollup_measures";
import {
   isPersistedResultSourceID,
   materializeKindOf,
   pairKeyColumns,
   pairLevelRowColumn,
   isRollupOrigin,
   originOfTable,
   splitSourceID,
   type TableOrigin,
   type MaterializePlan,
   type OverStoredBase,
   type PersistedQueryPlan,
   type PersistSourceGateClassification,
   type PersistSourceGateOutcome,
   type TablePlan,
} from "../domain/table_plans";
import {
   materializeRefusalFinding,
   inlineColumnLiveFinding,
   pairFullRefreshFinding,
   extensionRefusal,
   extensionFullRefreshFinding,
   extensionKeepsMovedRowsFinding,
} from "./materialize_plan";
import { runContainedLeg, type LegOutcome } from "./leg_containment";
import {
   persistedViewCompanionHref,
   ROLLUP_COMPANION_SUFFIX,
   rollupCompanionURLOf,
} from "../text/read_text";
import {
   reportCompanionFailure,
   tryCompileMaterializeCompanion,
   type CrossFileCompanions,
} from "./materialize_compile";
export {
   newCrossFileCompanions,
   type CrossFileCompanions,
} from "./materialize_compile";
import {
   PERSIST_VIEW_NOT_BUILT,
   persistedQueryReadsGivenRefusal,
   persistedQueryRefusalFinding,
   persistedViewReadsGivenRefusal,
   persistedViewRefusalFinding,
} from "./persisted_view";
import {
   PERSIST_QUERY_NOT_BUILT,
   declaredPersistQueries,
   persistQueryInvalidFindings,
   persistQueryKeyFindings,
   type DeclaredPersistQuery,
} from "./persisted_query";
import { tryCompilePersistedViewCompanion } from "./persisted_view_compile";
import { overStoredProven, sameColumnsOverStandIn } from "./over_stored_proof";
import {
   materializedUpstream,
   placementReason,
   reachedUpstreams,
   UPSTREAM_TABLE_UNUSABLE_REASON,
} from "./downstream_upstreams";
import type {
   BoundStorageColumns,
   BoundStorageContract,
   BoundTableContract,
   ChainStringReadsRequest,
   PlanChainBuildText,
   PlanChainStringReads,
   UpstreamStringCapabilityOf,
} from "../domain/chain_build";
import {
   capabilityFingerprint,
   type StringReads,
   stringReadsVerdict,
   unboundStringReadsRefusal,
   type UpstreamStringCapability,
   unreadableStringsRefusal,
   unstoredReadRefusal,
   warehouseReachRefusal,
} from "../domain/string_reads";
import { capabilitiesOf } from "../domain/dialect";
import {
   type ColumnContract,
   dialectReadsCollations,
   pairLeafCheckFailure,
} from "../domain/column_contract";
import { reachPersisted, SourceMap } from "../text/source_map";
import { authorModelReachContext } from "../text/author_model";
import { quotedIdentifier } from "../../malloy_text";
import type {
   PersistedViewPlan,
   StoredInDestination,
} from "../domain/table_plans";
import {
   compilePersistOverStored,
   standInUpstream,
   type StorageOverStored,
   storedColumnsOf,
} from "./storage_over_stored";
import { deletingWindowsOf } from "./rolling_window";
import { storedMaterializeUpstream } from "./stored_base_copy";
import {
   tryCompileRollupCompanion,
   type MaterializedBases,
} from "./rollup_compile";
import { companionTargets, type PersistLegSource } from "./persist_compile";
import {
   nearestPersistUpstreams,
   persistOwnerAlongChain,
   selectPersistSources,
} from "./persist_plan";
import {
   rollupGateEnforcedAtRead,
   rollupReadsGivenRefusal,
   rollupRefusalFinding,
} from "./rollup_plan";
import {
   resolveConnectionTypes,
   resolveRemoteConnectionTypes,
   resolveManagedConnections,
} from "../../connection_type";
import { sourceReads } from "../../governance/ir/source_reads";
import { collectAccessReads } from "./access_closure";
import {
   admitGivenPositions,
   currentTimeReadsOf,
   storedAsOfBuild,
   type DynamicTerm,
} from "./persist_dynamic_terms";
import {
   declaredStorage,
   deriveAnnotationFields,
   deriveColumns,
} from "./persist_source_fields";
import { quoteIdentifier } from "../../quoting";
import {
   addressSQL,
   buildSQLOf,
   compilerBuildId,
   computeSourceEntityId,
   foldDistinctTableNames,
   isUnkeyable,
   planAddresses,
   planAddressOf,
   attachBuildTarget,
   plannedSources,
   plannedTargetOf,
   presentAs,
   renameBuildSourceIDs,
   resolveConnectionDigests,
   withoutSourceIDs,
   sourceBuildsOf,
   upstreamSchemasOfSource,
   upstreamTablesOf,
   type PlanAddresses,
} from "./addressing";
import { tableReadsOf, withReadEdges } from "./table_reads";
import {
   columnOriginsOf,
   type UpstreamSchemaReadings,
   type UpstreamTable,
   upstreamTableKey,
} from "../domain/upstream_schemas";
import {
   containerOfTableName,
   missingContainerReason,
   type TargetContainer,
   targetContainerKey,
   type TargetContainerReadings,
} from "../domain/target_containers";
import {
   edgesBySourceID,
   materializePlansOf,
   type CompiledBuildPlan as PlannedBuild,
   type ServedThroughFreshness,
   type SourceBuild,
   stringCapabilityKey,
} from "../domain/compiled_build_plan";
import {
   isFreshnessFallback,
   narrowestFreshness,
   type DeclaredFreshness,
} from "../domain/freshness";
import {
   databaseRefusalsByAddress,
   collectDatabaseSourceEligibility,
   collectSourceEligibility,
   EligibilityCheckFailed,
   planVerdicts,
   refuseCollidingMaterialize,
   refuseRewrittenNames,
   sharedTables,
   withoutSources,
   type TableVerdict,
} from "./eligibility_collect";
import {
   countRefusal,
   noModelGateLines,
   type AsOfBuildSource,
   type EligibilityRefusals,
   type ModelGateLines,
   type PackagePlan,
   type PersistedViewName,
   type RefusalNotices,
   type RefusedRollup,
   type TablePlanData,
} from "../domain/package_plan";
import { resolveFreshness, resolveQueryMetadata } from "./plan_layers";
import {
   finalizeOmissions,
   omittedByID,
   type Omission,
   type OmittedSourceReason,
} from "../domain/omitted_sources";

// Addressing, plan layers and eligibility collection live in their own
// modules; re-exported here for build_plan's importers.
export {
   addressSQL,
   buildSQLOf,
   compiledSourceIDOf,
   compilerBuildId,
   computeSourceEntityId,
   foldDistinctTableNames,
   planAddresses,
   plannedSources,
   sourceBuildsOf,
} from "./addressing";
export {
   materializePlansOf,
   type SourceBuild,
} from "../domain/compiled_build_plan";
export { sharedTables, tierGateInputs } from "./eligibility_collect";
export {
   composeDeclaredQueryMetadata,
   resolveFreshness,
   resolveQueryMetadata,
   type ReadableTag,
} from "./plan_layers";

export { deriveAnnotationFields, deriveColumns } from "./persist_source_fields";
export {
   collectPlanDiagnostics,
   observeUnscopedPlanDiagnostics,
} from "./plan_diagnostics";
import type { WirePackageMaterialization } from "./plan_layers";
import type { BuildPlanPackage } from "../domain/plan_input";

type WireBuildGraph = components["schemas"]["BuildGraph"];
type WirePersistSourcePlan = components["schemas"]["PersistSourcePlan"];
type WireTableRead = components["schemas"]["TableRead"];
type WireRefusedSource = components["schemas"]["RefusedSource"];
type WireStrippedTerm = components["schemas"]["StrippedTerm"];
type WireJoinedTerms = components["schemas"]["JoinedTerms"];
type BuildPlan = components["schemas"]["BuildPlan"];
export type { WirePackageMaterialization };

export type { BuildPlanPackage };

/**
 * A package's compiled build plan (`domain/compiled_build_plan.ts`), its
 * annotation findings typed as the planner reports them.
 */
export type CompiledBuildPlan = PlannedBuild<PackageAnnotationFinding>;

/**
 * A compiled build plan {@link finishBuildPlan} finished: its folds and
 * addresses decided, its sources refused alone, and every part a plan's
 * outcome reads present.
 */
export type FinishedBuildPlan = CompiledBuildPlan &
   Required<
      Pick<
         CompiledBuildPlan,
         | "tableFolds"
         | "addresses"
         | "annotationFindings"
         | "modelGateLines"
         | "omittedSources"
      >
   >;

function wireTerm(term: DynamicTerm): WireStrippedTerm {
   return { code: term.code, givens: term.givens };
}

/**
 * The plan's `strippedTerms` and `joinedTerms` for one source. Omits a field
 * rather than reporting a wrong one (the gate normally refuses such a source
 * first). Informational only: the build re-resolves these.
 */
function planDynamicFields(source: PersistSource): {
   strippedTerms?: WireStrippedTerm[];
   joinedTerms?: WireJoinedTerms[];
} {
   const out: {
      strippedTerms?: WireStrippedTerm[];
      joinedTerms?: WireJoinedTerms[];
   } = {};
   const classified = admitGivenPositions(source);
   if (classified.ok && classified.terms.length > 0) {
      out.strippedTerms = classified.terms.map(wireTerm);
   }
   if (classified.ok && classified.joinedTerms?.length) {
      out.joinedTerms = classified.joinedTerms.map((joined) => ({
         alias: joined.alias,
         source: joined.source,
         terms: joined.terms.map(wireTerm),
      }));
   }
   return out;
}

/**
 * The stored column a source's field is read from, by the field's name: the
 * column's own name, which a renamed field's definition keeps (`name`) beside
 * the one the source gives it (`as`), and which the build SQL emits. A field
 * the definition does not name maps to itself.
 */
export function storedColumnOf(
   persistSource: PersistSource,
): (field: string) => string {
   const columnOf = new Map<string, string>();
   const def = sourceDefOf(persistSource) as { fields?: unknown[] } | null;
   for (const f of def?.fields ?? []) {
      const { name, as } = f as { name?: unknown; as?: unknown };
      if (typeof name !== "string") continue;
      columnOf.set(typeof as === "string" ? as : name, name);
   }
   return (field) => columnOf.get(field) ?? field;
}

/**
 * The columns a source's stored table holds, by the names its build SQL emits
 * them under, or a throw: every column the source declares, public or hidden
 * (`private:`, `internal:`), so a hidden measure or dimension over one is
 * served from the table. A renamed column is stored under the name its query
 * gives it, which the served copy renames again. A column the source drops
 * with `except:` is not one of its fields, so it is not stored. The strict
 * counterpart to {@link deriveColumns}: this list decides what gets WRITTEN,
 * so "unknown" must not read as "nothing to narrow". Empty throws too.
 *
 * An array column (a BigQuery `ARRAY`, a DuckDB or Postgres list, a
 * persisted query's `nest:`) is stored too, as the destination's list of
 * the element type, and so is a record column (a BigQuery `STRUCT`, a
 * DuckDB `STRUCT`), as the destination's struct of the mapped field types:
 * Malloy types either as a source of its own (an `ExploreField`), not an
 * atomic field, and leaving it out of the table sent every query on a
 * `#(materialize)` source over it live.
 */
export function storedColumnNames(persistSource: PersistSource): string[] {
   let names: string[];
   try {
      const columnOf = storedColumnOf(persistSource);
      names = exploreOf(persistSource)
         .intrinsicFields.filter((f) => f.isAtomicField() || isNestedColumn(f))
         .map((f) => columnOf(f.name))
         .filter((n): n is string => typeof n === "string" && n.length > 0);
   } catch (err) {
      throw new Error(
         `the compiled source's field list could not be read (${errMessage(err)})`,
      );
   }
   if (names.length === 0) {
      throw new Error("the compiled source declares no atomic columns");
   }
   return names;
}

/**
 * Whether an intrinsic field is an array or record column the table reads
 * (a list of scalars or of records, or a struct): intrinsic excludes joins
 * and computed fields, so an intrinsic source-typed field is a column.
 */
function isNestedColumn(field: unknown): boolean {
   const f = field as { isExploreField?: () => boolean };
   return f.isExploreField?.() === true;
}

/**
 * Wrap a source's build SQL to project the columns its stored table holds
 * ({@link storedColumnNames}). The build SQL emits every underlying column,
 * one the source drops with `except:` included, which is left out.
 *
 * A hidden column's values are AT REST in the destination, readable by anyone
 * with direct access to it; reads THROUGH Publisher go through the served
 * copy, which hides the column again exactly as the source does. Applies to
 * both storage build paths.
 *
 * Fails CLOSED: an undeterminable column surface refuses the build before any
 * SQL runs, leaving the previous generation serving. Records nothing: a run
 * counts the refusal (`run/run_plan.ts`); a simulated build does not.
 *
 * @throws {MaterializationEligibilityError} (HTTP 422) naming the source.
 */
export function projectToStoredColumns(
   persistSource: PersistSource,
   buildSQL: string,
): string {
   let cols: string[];
   try {
      cols = storedColumnNames(persistSource);
   } catch (err) {
      throw new MaterializationEligibilityError({
         reason: "public_surface_unknown",
         message:
            `Source '${persistSource.name}' cannot be materialized into a ` +
            `storage destination: its column surface could not be ` +
            `determined — ${errMessage(err)}. The publisher writes a stored ` +
            `table's columns as the source declares them, so it refuses the ` +
            `build rather than materialize columns the source drops. This ` +
            `usually means the compiled-source shape changed; drop 'storage=' ` +
            `to serve this source live in the meantime.`,
      });
   }
   const projection = cols
      .map((n) => quoteIdentifier(n, persistSource.dialectName))
      .join(", ");
   return `SELECT ${projection} FROM (${buildSQL}) AS __public`;
}

/**
 * Resolve a Map<name, Connection> for the names a step is about to touch.
 * The package's MalloyConfig caches each lookup, so repeated calls are cheap.
 * A failed lookup is logged and omitted; downstream code reports the missing
 * connection explicitly.
 */
export async function resolvePackageConnections(
   pkg: { getMalloyConnection(name: string): Promise<MalloyConnection> },
   names: Iterable<string>,
): Promise<Map<string, MalloyConnection>> {
   const map = new Map<string, MalloyConnection>();
   const seen = new Set<string>();
   for (const name of names) {
      if (!name || seen.has(name)) continue;
      seen.add(name);
      try {
         map.set(name, await pkg.getMalloyConnection(name));
      } catch (err) {
         reportPlanDiagnostic(
            "warn",
            "connection_unresolved",
            `Failed to resolve connection ${name}`,
            {
               connectionName: name,
               code: errorCodeOf(err),
            },
         );
      }
   }
   return map;
}

/**
 * Classify one persist source's entry-point `#(authorize)` gate(s) and decide
 * whether it is `attributed` — see {@link PersistSourceGateOutcome}.
 *
 * `materializer` MUST be the one that compiled `modelDef`: a fresh `loadModel`
 * mints a new given identity per call (see `liftGateCondition`).
 *
 * Each `GateEntry` is one AND'd group; groups combine by enforcement's dominance
 * rule — refuse if ANY group rejects, else `row_level`. No gate at all is
 * vacuously `row_level`; `attributed` still catches a gate behind a join.
 *
 * Fails CLOSED: any throw records `rejected` + `attributed: false`.
 *
 * Network-free: the lift compiles a probe through the already-loaded
 * materializer, generating SQL text only. This is the only place the
 * `row_level`/`rejected` outcome is computed (load-time probe validation keeps
 * only warnings).
 */
export async function classifyPersistSourceGate(
   persistSource: { _sourceDef: SourceDef; sourceID: string },
   modelDef: ModelDef,
   materializer: ModelMaterializer,
   deps: GateClassificationDeps,
   cacheScope: string,
): Promise<PersistSourceGateOutcome> {
   try {
      const entryStruct = sourceDefOf(persistSource) as SourceDef;
      const groups = collectEntryPointGates(
         entryStruct,
         modelDef,
         new Set(),
         // This IS the entry point (`treatAsOwnGate`).
         true,
      );
      const graftScope: GraftScope = { modelDef, materializer, cacheScope };
      let classification: PersistSourceGateClassification = "row_level";
      for (const group of groups) {
         const shape = await resolveGateShape(
            group,
            modelDef,
            graftScope,
            deps,
         );
         if (shape.shape === "rejected") {
            classification = "rejected";
            break;
         }
      }
      // A row filter read off another level (a derivation's base, or an
      // ancestor the entry point extends), not the entry point's own note.
      const inheritedRowFilter = groups.some(
         (g) => g.route === "access_filter" && g.selfContained,
      );
      return {
         classification,
         attributed: isAuthorizeAttributedToEntryPoint(persistSource),
         ...(inheritedRowFilter ? { inheritedRowFilter } : {}),
      };
   } catch (err) {
      reportPlanDiagnostic(
         "warn",
         "persist_gate_unclassified",
         "Failed to classify persist source gate; refusing",
         {
            sourceID: persistSource.sourceID,
            code: errorCodeOf(err),
         },
      );
      return { classification: "rejected", attributed: false };
   }
}

/**
 * The per-model pieces of a package build plan, accumulated over its models
 * in model order. {@link compilePackageBuildPlan} fills one on the main
 * thread; the package-load worker fills one from the models it already
 * compiled, so a load does not compile the package a second time.
 */
export interface BuildPlanParts {
   builds: SourceBuild[];
   /** See {@link CompiledBuildPlan.tables}. */
   tables: Record<string, TablePlan>;
   /** Findings on the `#@` annotations of this model's sources (see annotation_reader). */
   annotationFindings: PackageAnnotationFinding[];
   /**
    * Each model's own load-failure lines (plan/load_gate_text.ts), so a run
    * over the files reads them as the load does.
    */
   modelGateLines: ModelGateLines;
   /** See {@link CompiledBuildPlan.persistedViews}. */
   persistedViews: Record<string, PersistedViewName>;
   /** See {@link CompiledBuildPlan.omittedSources}. */
   omittedSources: Omission[];
   /** See {@link CompiledBuildPlan.accessReads}: every model's, merged. */
   accessReads: string[];
   /** See {@link CompiledBuildPlan.stringCapabilityReads}: every model's. */
   stringCapabilityReads: Record<string, string>;
   /** See {@link CompiledBuildPlan.servedThroughFreshness}: every model's. */
   servedThroughFreshness: Record<string, ServedThroughFreshness>;
}

export function emptyBuildPlanParts(): BuildPlanParts {
   return {
      builds: [],
      tables: {},
      annotationFindings: [],
      modelGateLines: noModelGateLines(),
      persistedViews: {},
      omittedSources: [],
      accessReads: [],
      stringCapabilityReads: {},
      servedThroughFreshness: {},
   };
}

/**
 * Append `from` to `into`, as if `from`'s model had been collected into `into`
 * directly. Merging per-model parts in model order gives the same parts as
 * collecting the models into one, in that order: a table a later model plans
 * again (an imported `#@ persist` source, walked by each model that imports
 * it) is the later model's.
 */
export function mergeBuildPlanParts(
   into: BuildPlanParts,
   from: BuildPlanParts,
): void {
   into.builds.push(...from.builds);
   Object.assign(into.tables, from.tables);
   into.omittedSources.push(...from.omittedSources);
   for (const finding of from.annotationFindings) {
      addAnnotationFinding(into, finding);
   }
   into.modelGateLines.nearMiss.push(...from.modelGateLines.nearMiss);
   into.modelGateLines.nameProblems.push(...from.modelGateLines.nameProblems);
   Object.assign(into.persistedViews, from.persistedViews);
   into.accessReads = [
      ...new Set([...into.accessReads, ...from.accessReads]),
   ].sort();
   Object.assign(into.stringCapabilityReads, from.stringCapabilityReads);
   Object.assign(into.servedThroughFreshness, from.servedThroughFreshness);
}

/**
 * Add a finding once. A model that imports another walks the imported persist
 * sources again, and each walk would otherwise report the same finding, so a
 * finding is keyed by what it says and where (findings are attributed to the
 * DECLARING model, so both walks produce the same key).
 */
function addAnnotationFinding(
   parts: Pick<BuildPlanParts, "annotationFindings">,
   finding: PackageAnnotationFinding,
): void {
   const key = (f: PackageAnnotationFinding) =>
      [f.code, f.model ?? "", f.subject ?? "", f.message].join("\u0000");
   const k = key(finding);
   if (!parts.annotationFindings.some((f) => key(f) === k)) {
      parts.annotationFindings.push(finding);
   }
}

/** Whether a persist source declares an incremental refresh, read like the planner does. */
function isIncrementalSource(source: PersistSource): boolean {
   try {
      return deriveAnnotationFields(source).refresh === "incremental";
   } catch {
      return false;
   }
}

/** What every planned table records of its source: the source, its target, its model. */
function plannedFacts(
   source: PersistSource,
   modelPath: string,
): Pick<TablePlan, "source" | "target" | "modelPath" | "columnOrigins"> {
   const target = plannedTargetOf(source);
   const columnOrigins = columnOriginsOf(sourceDefOf(source));
   return {
      source,
      ...(target ? { target } : {}),
      modelPath,
      ...(columnOrigins.size > 0 ? { columnOrigins } : {}),
   };
}

/**
 * A companion compile's refusals, as findings, and the sources it left out,
 * added to `parts`, and its failure logged once: the start every generated
 * companion shares.
 */
function addCompanionOutcome(
   parts: BuildPlanParts,
   findings: readonly PackageAnnotationFinding[],
   omitted: readonly Omission[] | undefined,
   failed?: { failure: CompanionFailure | undefined; modelPath: string },
): void {
   for (const finding of findings) addAnnotationFinding(parts, finding);
   parts.omittedSources.push(...(omitted ?? []));
   if (failed?.failure)
      reportCompanionFailure(failed.failure, failed.modelPath);
}

/**
 * `all` less every target whose build reads a given, each of whose sources
 * is handed to `refuse`: a table would hold one given value's rows, served
 * to every caller.
 */
function withoutGivenReadingTargets<
   T extends {
      connections: {
         targets: { readsGivens?: boolean; sources: PersistSource[] }[];
      }[];
   },
>(all: T, refuse: (source: PersistSource) => void): T {
   for (const target of all.connections.flatMap((c) => c.targets)) {
      if (!target.readsGivens) continue;
      for (const source of target.sources) refuse(source);
   }
   return {
      ...all,
      connections: all.connections.map((c) => ({
         ...c,
         targets: c.targets.filter((t) => !t.readsGivens),
      })),
   };
}

/** The gate classification's deps over `model`'s givens, for `modelPath`. */
function gateDepsFor(
   model: MalloyModel,
   modelPath: string,
): GateClassificationDeps {
   const givens = Array.from(model.givens.values()) as unknown as MalloyGiven[];
   return createGateClassificationDeps(givens.map(malloyGivenToApi), modelPath);
}

/**
 * Add the generated `#(materialize)` build sources of one author model to
 * `parts`, as the rollup companion's are added: whole builds (so a generated
 * source orders after a persisted source it reads), and only the generated
 * sources as planned sources, under the AUTHOR's model path, where the
 * annotation is changed. Each is judged by the same gates as any persist source.
 * Returns the companion's plans and files, which the model's rollup companion
 * reads (a rollup over a stored `#(materialize)` base), or undefined.
 */
async function collectGeneratedMaterialize(
   parts: BuildPlanParts,
   args: {
      modelPath: string;
      packagePath: string;
      getRuntime: SynthesizedRuntimeFactory;
      /** The author's compiled model, and the materializer that compiled it. */
      malloyModel: MalloyModel;
      materializer: ModelMaterializer;
      keyCheckCompilers?: Map<string, KeyCheckCompiler>;
      crossFileCompanions?: CrossFileCompanions;
      boundTableContract?: BoundTableContract;
   },
): Promise<MaterializedBases | undefined> {
   const authorDef: ModelDef = modelDefOf(args.malloyModel);
   const { generated, refused, omitted, failure } =
      await tryCompileMaterializeCompanion({
         ...args,
         contents: authorDef.contents ?? {},
         givens: authorDef.givens ?? {},
         sourceRegistry: (authorDef as { sourceRegistry?: unknown })
            .sourceRegistry,
         imports: (authorDef as { imports?: unknown }).imports,
         // The caller-dependence probes compile against the author's model,
         // never run.
         probe: args.materializer,
      });
   addCompanionOutcome(
      parts,
      refused.map((r) => materializeRefusalFinding(r, args.modelPath)),
      omitted,
      { failure, modelPath: args.modelPath },
   );
   if (!generated) return undefined;
   for (const [key, compile] of generated.checkCompilers) {
      args.keyCheckCompilers?.set(key, compile);
   }
   for (const plan of generated.plans) {
      if (plan.pairFullRefresh) {
         addAnnotationFinding(
            parts,
            pairFullRefreshFinding(plan, plan.pairFullRefresh, args.modelPath),
         );
      }
      const inlineLive = inlineColumnLiveFinding(
         plan,
         authorDef.contents ?? {},
         args.modelPath,
      );
      if (inlineLive) addAnnotationFinding(parts, inlineLive);
      const reseeds = extensionFullRefreshFinding(plan, args.modelPath);
      if (reseeds) addAnnotationFinding(parts, reseeds);
      const keeps = extensionKeepsMovedRowsFinding(plan, args.modelPath);
      if (keeps) addAnnotationFinding(parts, keeps);
   }
   const targets = await generated.runtime.getBuildTargets(generated.model);
   const planByName = new Map(
      generated.plans.map((p) => [p.buildSourceName, p]),
   );
   // Each generated source is presented as the author's source it builds: its
   // name and sourceID are the author's everywhere past this point, and
   // `<src>__mat` stays inside the companion file. The author's sourceID is
   // free: a source that is both `#@ persist` and `#(materialize)` is refused.
   const generatedPlans = new Map<PersistSource, MaterializePlan>();
   const rename = new Map<string, string>();
   // A build source of another file's companion, which a cross-file
   // extension's build reads: that file plans its table, and this
   // model's builds name it by the author's source, so the extension orders
   // after it.
   const ownIDs = new Set(generated.plans.map((p) => p.sourceID));
   for (const [from, to] of generated.renames) {
      if (!ownIDs.has(to)) rename.set(from, to);
   }
   for (const source of plannedSources(targets)) {
      if (rename.has(source.sourceID)) continue;
      const plan = planByName.get(source.name);
      if (!plan) continue;
      generatedPlans.set(source, plan);
      rename.set(source.sourceID, plan.sourceID);
   }
   // A source declared in a generated file that no plan names (a parent an
   // extension's build copy re-roots on its build source, and the extension
   // over it) is on that build source's table: not a build of its own.
   // So is an author's source this leg plans that Malloy's walk names in its
   // own right, which happens only when it inherits a `#@ persist`: its table
   // is the generated build source's, and its rows are its parent's table
   // with its own refinements, which the build reads through that parent.
   const unplannedGenerated = (id: string) =>
      !rename.has(id) &&
      (ownIDs.has(id) ||
         generated.generatedURLs.has(splitSourceID(id)?.url ?? ""));
   parts.builds.push(
      ...sourceBuildsOf(targets).map((b) =>
         renameBuildSourceIDs(withoutSourceIDs(b, unplannedGenerated), rename),
      ),
   );
   // The gate is the author's, on the author's source, reading the author's
   // givens: classified there. The companion imports the source but declares
   // none of its givens, so a gate reading one never lifts in it.
   const deps = gateDepsFor(args.malloyModel, args.modelPath);
   for (const [generatedSource, plan] of generatedPlans) {
      const source = presentAs(generatedSource, {
         name: plan.sourceName,
         sourceID: plan.sourceID,
      });
      const sourceID = plan.sourceID;
      const unusableUpstream = pairParentUnusable(
         plan,
         args.boundTableContract,
      );
      parts.tables[sourceID] = {
         kind: materializeKindOf(plan),
         ...plannedFacts(source, args.modelPath),
         materialize: plan,
         ...(unusableUpstream
            ? { unusableUpstream, unusableUnlessParentRebuilt: true as const }
            : {}),
         gate: await authorSourceGate(sourceID, authorDef, {
            materializer: args.materializer,
            deps,
            modelPath: args.modelPath,
         }),
      };
   }
   return { plans: generated.plans, files: generated.files };
}

/**
 * Why an extension table over a pair-table parent (`ChainMode.pair`) cannot
 * build over the parent's bound table: its contract records a leaf key check its
 * re-root relies on as failed, or records none. Judged here when the
 * package has bound a contract for the parent's table, so a failure the
 * bind already holds is never found again by a build (`schema_incompatible`
 * for the same table twice); undefined otherwise, when a parent built in
 * the same run, or never bound, is judged at build (run/pair_leaf_gate.ts).
 * Recorded on the table rather than refused here: a run that rebuilds the
 * parent before the extension judges the parent's fresh table at build
 * instead, and any other run refuses the extension with this reason before
 * building anything (instructed_build.ts, `assertPairLeafKeysOfParent`).
 */
function pairParentUnusable(
   plan: MaterializePlan,
   boundContract: BoundTableContract | undefined,
): string | undefined {
   const over = plan.buildsOver;
   const leafKeys = over?.mode.pair?.leafKeys;
   if (!over || !leafKeys?.length || !boundContract) return undefined;
   // Where the parent's table is: on the extension's own tier, or the
   // warehouse a `storage=` extension's build reads it in. One in another
   // destination is judged at build.
   const tier = over.mode.tier;
   if (tier === "across_destinations") return undefined;
   const contract = boundContract(
      over.sourceID,
      tier === "same" ? plan.persist.storage : undefined,
   );
   if (!contract) return undefined;
   const what = pairLeafCheckFailure(contract, leafKeys);
   if (what === undefined) return undefined;
   return (
      `it extends '${over.sourceName}', whose pair table it is built over ` +
      `with its join put back, and the leaf key check of its inlined ` +
      `join_many, which that build relies on, ${what} when the table was ` +
      `built; it builds once the parent's table records the check passed`
   );
}

/**
 * The gate of the author's source `sourceID`, classified on the author's model
 * where its givens are declared, by sourceID (the keying rule), never by name.
 * A source the model does not hold is `rejected`.
 */
async function authorSourceGate(
   sourceID: string,
   authorDef: ModelDef,
   args: {
      materializer: ModelMaterializer;
      deps: GateClassificationDeps;
      modelPath: string;
   },
): Promise<PersistSourceGateOutcome> {
   const authorSource = Object.values(authorDef.contents ?? {}).find(
      (object): object is SourceDef =>
         isSourceDef(object) && object.sourceID === sourceID,
   );
   return authorSource
      ? await classifyPersistSourceGate(
           { _sourceDef: authorSource, sourceID },
           authorDef,
           args.materializer,
           args.deps,
           args.modelPath,
        )
      : { classification: "rejected", attributed: false };
}

/**
 * The `#(rollup)` rollups a model declares:
 * one build source per rollup, planned only in the model that declares its
 * base, so a rollup is listed once however many models import the base. Each
 * keeps its compiled `sourceID` (`<rollup>@<declaring model>.preaggregate.malloy`)
 * and is reported under the declaring model's path.
 *
 * A rollup whose build reads a given is left out with a warning: its table
 * would hold one given value's rows, served to every caller.
 */
async function collectGeneratedRollups(
   parts: BuildPlanParts,
   args: {
      modelPath: string;
      packagePath: string;
      getRuntime: SynthesizedRuntimeFactory;
      modelDef: unknown;
      materialized?: MaterializedBases;
      /** The author's model, where a stored-base build's strings are read. */
      materializer: ModelMaterializer;
      stringReads?: StringReadsPorts;
      chainBuildText?: PlanChainBuildText;
      boundStorageColumns?: BoundStorageColumns;
   },
): Promise<void> {
   const { generated, refused, omitted, failure } =
      await tryCompileRollupCompanion(args);
   addCompanionOutcome(
      parts,
      refused.map((r) => rollupRefusalFinding(r, args.modelPath)),
      omitted,
      { failure, modelPath: args.modelPath },
   );
   if (!generated) return;
   const planByName = new Map(
      generated.plans.map((p) => [p.rollupSourceName, p]),
   );
   const targets = withoutGivenReadingTargets(
      await generated.runtime.getBuildTargets(generated.model),
      (source) => {
         const plan = planByName.get(source.name);
         if (!plan) return;
         addAnnotationFinding(
            parts,
            rollupRefusalFinding(
               rollupReadsGivenRefusal(plan, source),
               args.modelPath,
            ),
         );
      },
   );
   const kept: { source: PersistSource; plan: RollupPlan }[] = [];
   for (const source of plannedSources(targets)) {
      const plan = planByName.get(source.name);
      if (plan) kept.push({ source, plan });
   }
   parts.builds.push(...sourceBuildsOf(targets));
   if (kept.length === 0) return;
   const deps = gateDepsFor(generated.model, `${args.modelPath}#preaggregate`);
   for (const { source, plan } of kept) {
      const storedBase = generated.storedBaseBuilds.get(source.sourceID);
      const stringReads =
         storedBase && plan.storage !== undefined
            ? await planStringReads(
                 args.stringReads,
                 args.materializer,
                 {
                    rollup: {
                       baseName: plan.baseSourceName,
                       grain: plan.grainDimensions,
                       measures: plan.measures.map((m) => m.name),
                    },
                    stored: [storedBase.baseSourceID],
                 },
                 plan.storage,
                 {
                    modelDef: args.modelDef,
                    judged: parts.stringCapabilityReads,
                 },
              )
            : undefined;
      // Proven at plan, and recorded.
      const overStored = provenRollupOverStored(
         source,
         plan,
         generated.overStoredBases.get(source.sourceID),
         parts.tables,
      );
      const unusableUpstream =
         storedBase && plan.storage !== undefined
            ? storedBaseDecline(args, source, plan, storedBase, plan.storage)
            : !storedBase && !overStored.overStoredBase
              ? rollupOverDefinition(args, plan)
              : undefined;
      parts.tables[source.sourceID] = {
         kind: "rollup",
         ...(unusableUpstream ? { unusableUpstream } : {}),
         ...plannedFacts(source, args.modelPath),
         rollup: plan,
         ...overStored,
         ...(storedBase ? { storedBase } : {}),
         ...(stringReads ? { stringReads } : {}),
         gate: await classifyPersistSourceGate(
            source,
            modelDefOf(generated.model),
            generated.materializer,
            deps,
            `${args.modelPath}#preaggregate`,
         ),
      };
   }
}

/**
 * A rollup's build over its base's stored table, when its second compile
 * builds the planned table ({@link overStoredProven}): over a `#(materialize)`
 * base (its table planned before the rollups), the compile re-roots the base
 * on its build source; over a `#@ persist` one, it does not. The run still
 * checks the base is a database `#@ persist` or `#(materialize)` table.
 * Empty otherwise.
 */
function provenRollupOverStored(
   source: PersistSource,
   plan: RollupPlan,
   variant: OverStoredBase | undefined,
   tables: Readonly<Record<string, TablePlan>>,
): { overStoredBase?: OverStoredBase } {
   if (!variant) return {};
   // Over a `#@ persist` base, the address alone proves it: the base's own
   // table plan is collected after the companions'.
   if (!variant.baseBuildSource) {
      return overStoredProven(source, variant)
         ? { overStoredBase: variant }
         : {};
   }
   const baseID = variant.rerootedSourceID ?? plan.baseSourceID;
   const base = baseID === undefined ? undefined : tables[baseID];
   if (base?.kind !== "materialize") return {};
   return overStoredProven(source, variant, base.source)
      ? { overStoredBase: variant }
      : {};
}

/**
 * The plan's ports for the strings a `storage=` build over stored upstreams
 * compares (`domain/string_reads.ts`): `read` reads them from the author's
 * compile; `boundContract`, when the package has bound its tables, judges
 * them here against each upstream's bound contract, so a build that cannot
 * compare them as live does is refused at plan. Absent `read`, every such
 * build is refused. An upstream with no bound contract is judged at build
 * against the contract its table records then, and, when it is a
 * `#(materialize)` source on a dialect whose strings compare per column
 * (Postgres), here too, by how its source compares them live
 * (`capability`; absent, not read yet: refused).
 */
type StringReadsPorts = {
   read: PlanChainStringReads;
   boundContract?: BoundStorageContract;
   capability?: UpstreamStringCapabilityOf;
};

/**
 * Where {@link planStringReads} reads the upstreams a build stacks on (the
 * author's model, by sourceID) and records what it judged an unbound one by
 * (`BuildPlanParts.stringCapabilityReads`).
 */
type StringReadsUpstreams = {
   modelDef: unknown;
   judged: Record<string, string>;
};

/**
 * The strings the build `request` names compares in `destination`, read in
 * `materializer`'s model, refused here when every upstream it reads has a
 * bound contract and one of them does not compare a string as the build
 * needs, or when one it reads from an unbound `#(materialize)` upstream
 * does not by that upstream's source ({@link StringReadsPorts}).
 */
async function planStringReads(
   ports: StringReadsPorts | undefined,
   materializer: ModelMaterializer,
   request: ChainStringReadsRequest,
   destination: string,
   upstreams: StringReadsUpstreams,
): Promise<StringReads> {
   if (!ports) {
      return {
         refused: unreadableStringsRefusal(
            "this host does not read the strings a build over stored tables compares",
         ),
      };
   }
   let reads: StringReads;
   try {
      reads = await ports.read(
         (query) => materializer.loadQuery(query),
         request,
      );
   } catch {
      return {
         refused: unreadableStringsRefusal(
            "the strings it compares could not be read from its query",
         ),
      };
   }
   // A string read from no stored upstream's table refuses whatever is
   // bound: the build would read the warehouse, which no contract changes.
   const unstored = unstoredReadRefusal(reads);
   if (unstored !== undefined) return { refused: unstored, unstored: true };
   if ("refused" in reads) return reads;
   const contracts = new Map(
      request.stored.map((id) => [id, ports.boundContract?.(id, destination)]),
   );
   const why =
      ports.boundContract &&
      [...contracts.values()].every((c) => c !== undefined)
         ? boundStringReadsRefusal(reads, contracts, upstreams.modelDef)
         : unboundStringReadsRefusal(
              reads,
              await unboundCapabilities(
                 ports,
                 reads,
                 request.stored.filter((id) => contracts.get(id) === undefined),
                 destination,
                 upstreams,
              ),
           );
   return why === undefined ? reads : { refused: why };
}

/**
 * Why a build reading `reads` over its upstreams' bound contracts is refused
 * at plan, or undefined when it is not: a string whose upstream recorded
 * its verdict only as the fallback of a catalog read that did not complete
 * is not refused here. Its build fails, naming that upstream to rebuild
 * (`upstream_contract_unread`), and builds once a rebuild has read it.
 */
function boundStringReadsRefusal(
   reads: StringReads,
   contracts: ReadonlyMap<string, ColumnContract | undefined>,
   modelDef: unknown,
): string | undefined {
   const map = SourceMap.of(modelDef);
   const dialectOf = (id: string) =>
      (map.node(id)?.def as { dialect?: unknown } | undefined)?.dialect;
   const verdict = stringReadsVerdict(
      reads,
      contracts,
      (id) => dialectReadsCollations(dialectOf(id)),
      (id) => capabilitiesOf(dialectOf(id)).stringCollation,
   );
   return verdict !== undefined && "refused" in verdict
      ? verdict.refused
      : undefined;
}

/**
 * The capability of each of `unbound` that `reads` reads a string from and
 * that the plan judges by it: a `#(materialize)` upstream whose source's
 * dialect compares strings per column. Each is recorded in
 * `upstreams.judged`, so a later read that differs derives the plan again.
 * Any other unbound upstream is judged at build alone.
 */
async function unboundCapabilities(
   ports: StringReadsPorts,
   reads: StringReads,
   unbound: readonly string[],
   destination: string,
   upstreams: StringReadsUpstreams,
): Promise<
   Map<string, { name: string; capability: UpstreamStringCapability }>
> {
   const out = new Map<
      string,
      { name: string; capability: UpstreamStringCapability }
   >();
   if ("refused" in reads) return out;
   const map = SourceMap.of(upstreams.modelDef);
   for (const id of unbound) {
      if (!reads.reads.some((r) => r.upstream === id)) continue;
      const upstream = materializedUpstream(id, map);
      if (
         upstream === undefined ||
         capabilitiesOf(upstream.dialect).stringCollation !== "column"
      ) {
         continue;
      }
      const capability: UpstreamStringCapability = ports.capability
         ? await ports.capability(id).catch(() => "unread" as const)
         : "unread";
      upstreams.judged[stringCapabilityKey(id, destination)] =
         capabilityFingerprint(capability);
      out.set(id, { name: upstream.name, capability });
   }
   return out;
}

/**
 * Why a persisted view or query is refused at plan: it reads a
 * `#(materialize)` upstream's table it cannot build from, or it was offered
 * the build over its upstreams' tables and that compile failed (unless
 * `proven`). A view or query is never built from its definition over a
 * persisted upstream.
 */
function viewUnusableUpstream(
   generated: {
      overStoredUnusable: ReadonlyMap<string, string>;
      overStoredCandidates: ReadonlySet<string>;
      overStoredUpstreams: ReadonlyMap<string, readonly string[]>;
   },
   sourceID: string,
   proven: boolean,
): string | undefined {
   const unusable = generated.overStoredUnusable.get(sourceID);
   if (unusable !== undefined) return unusable;
   const declined =
      !proven && generated.overStoredCandidates.has(sourceID)
         ? (generated.overStoredUpstreams.get(sourceID) ?? [])
         : [];
   if (declined.length === 0) return undefined;
   const names = declined
      .map((id) => `'${splitSourceID(id)?.name ?? id}'`)
      .join(", ");
   return (
      `its build over the table of persisted upstream ${names} does not ` +
      `compile (it reads what that table does not hold, such as a measure ` +
      `or view of an inlined join's joined source)`
   );
}

/**
 * Why a rollup whose base reads a persisted upstream is refused when no
 * build over that upstream's table is planned for it (none was offered, or
 * its compile did not prove the planned table): it would be built from its
 * base's definition, recomputing the upstream from raw. Undefined for a
 * rollup over a base no persisted source is under, which builds from its
 * rows as planned.
 */
function rollupOverDefinition(
   args: {
      modelPath: string;
      packagePath: string;
      modelDef: unknown;
      materialized?: MaterializedBases;
   },
   plan: RollupPlan,
): string | undefined {
   if (plan.baseSourceID === undefined) return undefined;
   const map = SourceMap.of(args.modelDef);
   const base = map.node(plan.baseSourceID)?.def;
   if (base === undefined) return undefined;
   const upstreams = reachedUpstreams(base, args.modelDef, map);
   if (upstreams.length === 0) return undefined;
   const materialize = storedMaterializeUpstream(
      map,
      base,
      args.modelDef,
      path.join(args.packagePath, args.modelPath),
      args.materialized,
   );
   const why =
      materialize && "unusable" in materialize
         ? materialize.unusable
         : `no build over its upstream ` +
           `${upstreams.map((u) => `'${u.name}'`).join(", ")}'s table ` +
           `compiled to the planned table`;
   return `its base reads a persisted upstream, and ${why}`;
}

/**
 * Why a `storage=` rollup cannot be built over its base's table in its
 * destination, decided from the text it builds from there (the served
 * copy's chain text, over a stand-in of the base's table: its bound
 * columns, else the ones its build writes), or undefined when the text is
 * written. What the text compiles to over the real table is the build's to
 * find: it depends on that table's columns.
 */
function storedBaseDecline(
   args: {
      modelPath: string;
      modelDef: unknown;
      materialized?: MaterializedBases;
      chainBuildText?: PlanChainBuildText;
      boundStorageColumns?: BoundStorageColumns;
   },
   source: PersistSource,
   plan: RollupPlan,
   storedBase: {
      baseSourceID: string;
      companion: { url: string; text: string };
   },
   destination: string,
): string | undefined {
   const base = `its base '${plan.baseSourceName}''s table in '${destination}'`;
   if (!args.chainBuildText) {
      return `no served copy writes its text over ${base}`;
   }
   // As bound, else as its build writes them: a `#(materialize)` base's
   // compiled output, a `#@ persist` base's output fields.
   const columns =
      args.boundStorageColumns?.(storedBase.baseSourceID, destination) ??
      args.materialized?.plans.find(
         (p) => p.sourceID === storedBase.baseSourceID,
      )?.storedColumns ??
      storedColumnsOf(
         SourceMap.of(args.modelDef).node(storedBase.baseSourceID)?.def,
      );
   if (columns === undefined) {
      return `${base} holds no columns a stored table can stand in for`;
   }
   const text = args.chainBuildText(
      {
         downstream: { sourceID: source.sourceID, name: source.name },
         destination: { name: destination, schema: "main" },
         upstreams: [
            standInUpstream({
               handle: "publisher_stand_in_base",
               name: plan.baseSourceName,
               sourceID: storedBase.baseSourceID,
               destination,
               columns,
            }),
         ],
         rollup: {
            baseSourceID: storedBase.baseSourceID,
            companion: storedBase.companion,
         },
      },
      {
         modelPath: args.modelPath,
         modelDef: args.modelDef,
         ...(args.materialized
            ? {
                 materializePlans: Object.fromEntries(
                    args.materialized.plans.map((p) => [p.sourceID, p]),
                 ),
              }
            : {}),
      },
   );
   if (text === undefined) return `its model does not declare ${base}`;
   return "declined" in text
      ? `${base} cannot be re-rooted on that table: ${text.declined}`
      : undefined;
}

/**
 * A `storage=` view's or named query's compared strings, built in its
 * destination over its upstreams' stored tables (`stored`).
 */
function inDestinationStringReads(
   args: { materializer: ModelMaterializer; stringReads?: StringReadsPorts },
   stored: StoredInDestination,
   planned: PersistedViewPlan | PersistedQueryPlan,
   upstreams: StringReadsUpstreams,
): Promise<StringReads> {
   const run =
      planned.kind === "query"
         ? `run: ${quotedIdentifier(planned.queryName)}`
         : `run: ${quotedIdentifier(planned.sourceName)} -> ${quotedIdentifier(planned.viewName)}`;
   return planStringReads(
      args.stringReads,
      args.materializer,
      { run, stored: stored.upstreams.map((u) => u.sourceID) },
      planned.storage!,
      upstreams,
   );
}

/**
 * A chained `storage=` `#@ persist` source's compared strings: one that is
 * query-shaped (a query or a `.sql()` source) over upstreams stored in its
 * own destination, which its build stacks on there. Undefined for any other
 * source, and for one that shares the build of a stored upstream
 * ({@link sharesStoredBuild}).
 */
async function chainedStringReads(
   source: PersistSource,
   modelDef: ModelDef,
   materializer: ModelMaterializer,
   ports: StringReadsPorts | undefined,
   judged: Record<string, string>,
   /** The model's planned `#@ persist` sources, by sourceID. */
   planned: ReadonlyMap<string, PersistSource>,
): Promise<StringReads | undefined> {
   const destination = declaredStorage(source)?.trim();
   if (!destination) return undefined;
   const map = SourceMap.of(modelDef);
   const def = map.node(source.sourceID)?.def as { type?: unknown } | undefined;
   if (!isQueryShaped(def)) return undefined;
   // A persisted SQL source is a stored upstream here, as the chained build
   // stacks on its table: without it, a query over one recorded no reads and
   // its build refused ("its string reads were not recorded").
   const upstreams = reachedUpstreams(def, modelDef, map);
   const stored = upstreams
      .filter(
         (u) => u.storage === destination && u.sourceID !== source.sourceID,
      )
      .map((u) => u.sourceID);
   if (stored.length === 0) return undefined;
   if (sharesStoredBuild(source, stored, planned)) return undefined;
   const reads = await planStringReads(
      ports,
      materializer,
      { downstream: source.name, stored },
      destination,
      { modelDef, judged },
   );
   if (!("refused" in reads) || !reads.unstored) return reads;
   // Name what it reads instead, as a run would: the warehouse table and the
   // source that reaches it (`regions` through `daily_regional`).
   const persisted = new Set(upstreams.map((u) => u.sourceID));
   const reached = reachPersisted(
      authorModelReachContext(modelDef),
      source.name,
      (_name, sourceID) => persisted.has(sourceID),
   );
   return reached.raw
      ? {
           refused: `it ${warehouseReachRefusal(reached.rawReaches)}`,
           unstored: true,
        }
      : reads;
}

/**
 * Whether `source` runs the same build as one of its `stored` upstreams (an
 * `extend` of a stored source that adds no query of its own): the run then
 * copies that upstream's table as a projection, which compares nothing
 * (`sameBuildUpstream` in run/storage_build_strategy.ts, by the same
 * compiler key). An `extend` of an unstored query over a stored upstream
 * builds over that table, and compares what its query compares.
 */
function sharesStoredBuild(
   source: PersistSource,
   stored: readonly string[],
   planned: ReadonlyMap<string, PersistSource>,
): boolean {
   const keyOf = (s: PersistSource | undefined) => {
      if (!s) return undefined;
      try {
         return compilerBuildId(s);
      } catch {
         return undefined;
      }
   };
   const own = keyOf(source);
   return (
      own !== undefined && stored.some((id) => keyOf(planned.get(id)) === own)
   );
}

/**
 * The `#@ persist` views a model declares:
 * one generated build source per view, planned only in the model that
 * declares the view's source, so a view is listed once however many models
 * import it. Each keeps its compiled `sourceID`
 * (`<source>__<view>__view@<declaring model>.persist-view.malloy`) and is
 * reported under the declaring model's path. Its gate is its source's,
 * classified on the author's model, where the source's givens are declared.
 *
 * A view whose build reads a given is left out with a warning: its table
 * would hold one caller's result, served to every caller.
 */
async function collectGeneratedPersistedViews(
   parts: BuildPlanParts,
   args: {
      modelPath: string;
      packagePath: string;
      getRuntime: SynthesizedRuntimeFactory;
      malloyModel: MalloyModel;
      materializer: ModelMaterializer;
      /** The model's `#(materialize)` companion, when it compiled one. */
      materialized?: MaterializedBases;
      chainBuildText?: PlanChainBuildText;
      boundStorageColumns?: BoundStorageColumns;
      stringReads?: StringReadsPorts;
   },
): Promise<void> {
   const authorDef: ModelDef = modelDefOf(args.malloyModel);
   const { generated, refused, refusedQueries, omitted, failure } =
      await tryCompilePersistedViewCompanion({
         ...(args.materialized ? { materialized: args.materialized } : {}),
         ...(args.chainBuildText
            ? { chainBuildText: args.chainBuildText }
            : {}),
         ...(args.boundStorageColumns
            ? { boundStorageColumns: args.boundStorageColumns }
            : {}),
         packagePath: args.packagePath,
         modelPath: args.modelPath,
         modelDef: authorDef,
         materializer: args.materializer,
         getRuntime: args.getRuntime,
      });
   addCompanionOutcome(
      parts,
      [
         ...refused.map((r) => persistedViewRefusalFinding(r, args.modelPath)),
         ...refusedQueries.map((r) =>
            persistedQueryRefusalFinding(r, args.modelPath),
         ),
      ],
      omitted,
      { failure, modelPath: args.modelPath },
   );
   if (!generated) return;
   for (const plan of generated.plans) {
      parts.persistedViews[plan.buildSourceID] = {
         sourceName: plan.sourceName,
         viewName: plan.viewName,
      };
   }
   const planByName = new Map(
      generated.plans.map((p) => [p.buildSourceName, p]),
   );
   const queryByID = new Map(
      generated.queries.map((p) => [p.buildSourceID, p]),
   );
   const targets = withoutGivenReadingTargets(
      await generated.runtime.getBuildTargets(generated.model),
      (source) => {
         const plan = planByName.get(source.name);
         const query = queryByID.get(source.sourceID);
         if (plan) {
            addAnnotationFinding(
               parts,
               persistedViewRefusalFinding(
                  persistedViewReadsGivenRefusal(plan),
                  args.modelPath,
               ),
            );
         } else if (query) {
            addAnnotationFinding(
               parts,
               persistedQueryRefusalFinding(
                  persistedQueryReadsGivenRefusal(query),
                  args.modelPath,
               ),
            );
         }
      },
   );
   const ctx = {
      authorDef,
      materializer: args.materializer,
      deps: gateDepsFor(args.malloyModel, args.modelPath),
      modelPath: args.modelPath,
   };
   let kept = 0;
   for (const source of plannedSources(targets)) {
      const query = queryByID.get(source.sourceID);
      const plan = planByName.get(source.name);
      if (!query && !plan) continue;
      // Offered a build over its upstreams' tables: decided here, once,
      // and recorded. A compile that is not the planned table refuses it:
      // a downstream is never built by recomputing its upstreams from raw.
      // A candidate whose second compile failed builds from its definition.
      const overStoredBase = generated.overStoredSources.get(source.sourceID);
      if (overStoredBase) {
         const rerooted =
            overStoredBase.rerootedSourceID === undefined
               ? undefined
               : parts.tables[overStoredBase.rerootedSourceID];
         if (
            !overStoredProven(
               source,
               overStoredBase,
               // A pair table is re-rooted with its join put back.
               rerooted?.kind === "materialize" || rerooted?.kind === "pair"
                  ? rerooted.source
                  : undefined,
            )
         ) {
            const reason =
               "its build over its upstreams' stored tables did not compile " +
               "to the planned table (a Publisher bug worth reporting), and " +
               "a view or query is never built by recomputing its upstreams " +
               "from raw";
            addAnnotationFinding(
               parts,
               query
                  ? persistedQueryRefusalFinding(
                       {
                          queryName: query.queryName,
                          reason,
                          refusal: "generated_build_failed",
                          declaringURL: query.declaringURL,
                          ...(query.storage !== undefined
                             ? { storage: query.storage }
                             : {}),
                       },
                       args.modelPath,
                    )
                  : persistedViewRefusalFinding(
                       {
                          ...plan!,
                          reason,
                          outcome: { refused: "generated_build_failed" },
                       },
                       args.modelPath,
                    ),
            );
            continue;
         }
      }
      // A `storage=` view or query over upstreams in its own destination:
      // built from its text there, proven here, or refused (never
      // recomputed from raw).
      const inDestination = generated.storageOverStored.get(source.sourceID);
      const unbuildable =
         inDestination &&
         storageOverStoredRefusal(
            inDestination,
            source,
            query ?? plan!,
            args.modelPath,
         );
      if (unbuildable) {
         addAnnotationFinding(parts, unbuildable);
         continue;
      }
      kept++;
      const stringReads =
         inDestination && "stored" in inDestination
            ? await inDestinationStringReads(
                 args,
                 inDestination.stored,
                 query ?? plan!,
                 { modelDef: authorDef, judged: parts.stringCapabilityReads },
              )
            : undefined;
      // A persisted query's table is a view's, built from the same
      // companion and read by an exact call.
      const unusableUpstream = viewUnusableUpstream(
         generated,
         source.sourceID,
         overStoredBase !== undefined,
      );
      parts.tables[source.sourceID] = {
         kind: "view",
         ...plannedFacts(source, args.modelPath),
         ...(overStoredBase ? { overStoredBase } : {}),
         ...(unusableUpstream ? { unusableUpstream } : {}),
         ...(inDestination && "stored" in inDestination
            ? { storedInDestination: inDestination.stored }
            : {}),
         ...(stringReads ? { stringReads } : {}),
         gate: query
            ? await persistedQueryGate(source, query, ctx)
            : // The view's rows are its source's: its gate is the source's.
              await authorSourceGate(plan!.sourceID, authorDef, ctx),
      };
   }
   if (kept > 0) parts.builds.push(...sourceBuildsOf(targets));
}

/**
 * A persisted query's gate. Its rows are its run target's: the gate is the
 * run target's, read on the author's model (by sourceID), or an inline run
 * target's own, which the planner admits only when it has none.
 */
async function persistedQueryGate(
   source: PersistSource,
   query: PersistedQueryPlan,
   ctx: {
      authorDef: ModelDef;
      materializer: ModelMaterializer;
      deps: GateClassificationDeps;
      modelPath: string;
   },
): Promise<PersistSourceGateOutcome> {
   const runTarget =
      query.sourceID !== undefined
         ? Object.values(ctx.authorDef.contents ?? {}).find(
              (object): object is SourceDef =>
                 isSourceDef(object) && object.sourceID === query.sourceID,
           )
         : inlineRunTarget(ctx.authorDef, query.queryName);
   return runTarget
      ? await classifyPersistSourceGate(
           {
              _sourceDef: runTarget,
              sourceID: query.sourceID ?? source.sourceID,
           },
           ctx.authorDef,
           ctx.materializer,
           ctx.deps,
           ctx.modelPath,
        )
      : { classification: "rejected", attributed: false };
}

/**
 * The findings on the `#@ persist` named queries a model file DECLARES (an
 * importing model repeats nothing): a misspelled or retired key, and, with
 * `notBuilt`, the warning that the query is not built and is answered live.
 */
function collectPersistQueryFindings(
   parts: BuildPlanParts,
   args: {
      modelPath: string;
      packagePath: string;
      malloyModel: MalloyModel;
   },
): void {
   const modelFile = path.resolve(args.packagePath, args.modelPath);
   let queries: DeclaredPersistQuery[];
   try {
      queries = declaredPersistQueries(
         modelDefIfAny(args.malloyModel),
         (url) => {
            try {
               return path.resolve(fileURLToPath(url)) === modelFile;
            } catch {
               return false;
            }
         },
      );
   } catch {
      return;
   }
   for (const query of queries) {
      for (const finding of persistQueryKeyFindings(query, args.modelPath)) {
         addAnnotationFinding(parts, finding);
      }
      const invalid = persistQueryInvalidFindings(query, args.modelPath);
      for (const finding of invalid) addAnnotationFinding(parts, finding);
   }
}

/** The inline run target of the named query `name`, when it has one. */
function inlineRunTarget(
   modelDef: ModelDef,
   name: string,
): SourceDef | undefined {
   const query = (modelDef.contents ?? {})[name] as
      | { type?: unknown; structRef?: unknown }
      | undefined;
   const ref = query?.type === "query" ? query.structRef : undefined;
   return ref && typeof ref === "object" && isSourceDef(ref as never)
      ? (ref as SourceDef)
      : undefined;
}

/** Add the sources an access decision of `malloyModel` reads to `parts`. */
function addAccessReads(parts: BuildPlanParts, malloyModel: MalloyModel): void {
   const reads = new Set(parts.accessReads);
   collectAccessReads(modelDefOf(malloyModel)?.contents ?? {}, reads);
   parts.accessReads = [...reads].sort();
}

/**
 * Add one compiled `.malloy` model's builds, persist sources, dropped
 * `#@ persist` sources, rollups and gate outcomes to `parts`. `materializer`
 * must be the one that compiled `malloyModel` (gate classification grafts
 * probes onto it), and `runtime` the one it compiled in, which plans the
 * build. `getRuntime` builds the runtime a synthesized pre-aggregation model
 * compiles in.
 *
 * Imports nothing from `./model`: the package-load worker runs this, and the
 * renderer `./model` loads must not enter that isolate.
 */
export async function collectModelBuildPlan(
   parts: BuildPlanParts,
   args: {
      modelPath: string;
      packagePath: string;
      materializer: ModelMaterializer;
      malloyModel: MalloyModel;
      runtime: Runtime;
      getRuntime: SynthesizedRuntimeFactory;
      /**
       * Where each `#(materialize)` uniqueness check's compiler over a run's
       * compiler manifest is put, on a thread that runs builds; absent on the load
       * worker, whose plan crosses to the main thread as data.
       */
      keyCheckCompilers?: Map<string, KeyCheckCompiler>;
      /**
       * The package plan's companions of cross-file parents' files
       * (materialize_compile.ts), shared by every model the plan collects;
       * absent, each model compiles its own.
       */
      crossFileCompanions?: CrossFileCompanions;
      /**
       * The served copy's chain text, for a `storage=` view or query over
       * upstreams in its own destination (storage_over_stored.ts); absent,
       * such a view or query is refused.
       */
      chainBuildText?: PlanChainBuildText;
      /** The stored columns bound for an upstream (storage_over_stored.ts). */
      boundStorageColumns?: BoundStorageColumns;
      /** See {@link StringReadsPorts}. */
      stringReads?: StringReadsPorts;
      /**
       * The contract bound for a table, which judges an extension's build
       * over a pair-table parent at plan; absent, it is judged at build.
       */
      boundTableContract?: BoundTableContract;
   },
): Promise<void> {
   addAccessReads(parts, args.malloyModel);
   await collectGeneratedTables(parts, args);
   // Contained like every other leg: a throw costs this file's `#@ persist`
   // sources, never the package's plan.
   recordLegOutcome(
      parts,
      await runContainedLeg(
         parts,
         {
            kind: "persist",
            file: authorModelHref(args),
            // The file's own: an imported source is its declaring file's,
            // which plans it whatever happens here.
            sourceIDs: () =>
               selectPersistSources(
                  (modelDefOf(args.malloyModel).contents ?? {}) as Record<
                     string,
                     unknown
                  >,
                  (url) => sameFile(url, authorModelHref(args)),
                  args.modelPath,
               ).selected.map((s) => s.sourceID),
         },
         () => collectPersistLeg(parts, args),
      ),
      args.modelPath,
   );
}

type CollectArgs = Parameters<typeof collectModelBuildPlan>[1];

/**
 * One model's arguments to {@link collectModelBuildPlan}: its compile, the
 * package's plan ports (`BuildPlanPackage`, `domain/plan_input.ts`, which
 * says what each absent port means) and what the package's models share.
 * The one place a port becomes an argument, so the load worker, the main
 * thread and the corpus harness plan a model alike.
 */
export function modelPlanArgs(
   model: Pick<
      CollectArgs,
      | "modelPath"
      | "packagePath"
      | "materializer"
      | "malloyModel"
      | "runtime"
      | "getRuntime"
   >,
   ports: Pick<
      BuildPlanPackage,
      | "planChainBuildText"
      | "planChainStringReads"
      | "boundStorageColumns"
      | "boundStorageContract"
      | "boundTableContract"
      | "upstreamStringCapability"
   >,
   shared: Pick<CollectArgs, "crossFileCompanions" | "keyCheckCompilers"> = {},
): CollectArgs {
   return {
      ...model,
      ...shared,
      chainBuildText: ports.planChainBuildText,
      boundStorageColumns: ports.boundStorageColumns,
      boundTableContract: ports.boundTableContract,
      stringReads: ports.planChainStringReads && {
         read: ports.planChainStringReads,
         boundContract: ports.boundStorageContract,
         capability: ports.upstreamStringCapability,
      },
   };
}

/** The URL every source the model file declares carries after its `@`. */
function authorModelHref(
   args: Pick<CollectArgs, "packagePath" | "modelPath">,
): string {
   return pathToFileURL(path.resolve(args.packagePath, args.modelPath)).href;
}

/**
 * Whether two `file:` URLs name one file, however the path was spelled (a
 * symlinked directory, such as macOS's `/var` for `/private/var`); a URL that
 * is not a readable local file compares as text.
 */
function sameFile(a: string | undefined, b: string): boolean {
   if (a === undefined) return false;
   if (a === b) return true;
   try {
      return (
         fs.realpathSync(fileURLToPath(a)) === fs.realpathSync(fileURLToPath(b))
      );
   } catch {
      return false;
   }
}

/** Record a contained leg's failure: its omissions, and the failure logged once. */
function recordLegOutcome(
   parts: BuildPlanParts,
   outcome: LegOutcome<unknown>,
   modelPath: string,
): void {
   if (outcome.ok) return;
   addCompanionOutcome(
      parts,
      invalidIncrementalFindings(
         outcome.rolledBack as Record<string, TablePlan>,
      ),
      outcome.omitted,
      { failure: outcome.failure, modelPath },
   );
}

/**
 * The load-failure findings of each invalid incremental declaration on the
 * tables a failed leg had planned. The load reads these off the plan's
 * sources (load_gate_text.ts), and a rolled-back table is in no plan, so they
 * are read here, from the table alone, as malformed findings, which outlive
 * the rollback: an invalid declaration fails the load whatever happened to
 * the leg that planned it. The checks that compare two sources (a shared
 * address, a table-name collision) need a table that is planned; nothing
 * builds a rolled-back one.
 */
function invalidIncrementalFindings(
   tables: Readonly<Record<string, TablePlan>>,
): PackageAnnotationFinding[] {
   const declarations = collectIncrementalDeclarations(tables);
   return Object.entries(declarations).flatMap(([sourceID, declaration]) => {
      const table = tables[sourceID];
      const code =
         table.kind === "view"
            ? PERSIST_VIEW_INVALID_CODE
            : table.materialize
              ? MATERIALIZE_INVALID_CODE
              : PERSIST_INVALID_CODE;
      let storageDestination: string | undefined;
      try {
         storageDestination = declaredStorage(table.source)?.trim();
      } catch {
         storageDestination = undefined;
      }
      return incrementalPolicyRejections([
         {
            sourceName: table.source.name,
            ...(table.modelPath ? { modelPath: table.modelPath } : {}),
            dialect: table.source.dialectName,
            ...(storageDestination ? { storageDestination } : {}),
            declaration,
            invalidCode: code,
         },
      ]).map(
         (message): PackageAnnotationFinding => ({
            route: "@",
            tier: "malformed",
            code,
            message,
            subject: table.source.name,
            ...(table.modelPath ? { model: table.modelPath } : {}),
         }),
      );
   });
}

/**
 * What a failed `#(materialize)` leg takes with it: the file's persisted views
 * and rollups, which read its stored bases and would otherwise be planned as
 * though nothing were stored (built from raw); and, for every later model
 * that reaches this file as a cross-file parent's, a companion that says it
 * is unplanned, so an extension there is refused at plan rather than chained
 * over a table this plan never builds.
 */
function omitAfterMaterializeFailure(
   parts: BuildPlanParts,
   args: {
      viewFile: string;
      rollupFile: string;
      modelFile: string;
      crossFileCompanions: CrossFileCompanions | undefined;
   },
): void {
   for (const [kind, file] of [
      ["persisted_view", args.viewFile],
      ["rollup", args.rollupFile],
   ] as const) {
      parts.omittedSources.push(
         ...companionOmissions(kind, { file, names: undefined }),
      );
   }
   args.crossFileCompanions?.set(
      args.modelFile,
      Promise.resolve({
         unplanned: "planning its #(materialize) sources failed",
      }),
   );
}

/**
 * The persist leg over one model file: the sources it declares that the
 * persist leg owns, each given its `BuildTarget` by the file's companion and
 * every other fact read off the author's source in this compile; then the
 * sources a dot-directory file declares that this model reaches, which no
 * model list holds, each planned in that file's own compile.
 */
async function collectPersistLeg(
   parts: BuildPlanParts,
   args: CollectArgs,
): Promise<void> {
   const href = authorModelHref(args);
   await planPersistFile(parts, args, {
      href,
      modelPath: args.modelPath,
      model: args.malloyModel,
      materializer: args.materializer,
   });
   for (const file of dotDirectoryFiles(args)) {
      const modelPath = path
         .relative(args.packagePath, fileURLToPath(file.href))
         .split(path.sep)
         .join("/");
      let compiled;
      try {
         compiled = await GeneratedFiles.over(args.getRuntime).compile(
            new URL(file.href),
         );
      } catch {
         parts.omittedSources.push(
            ...omittedByID(file.sourceIDs, "persist_companion_failed"),
         );
         continue;
      }
      await planPersistFile(parts, args, {
         href: file.href,
         modelPath,
         model: compiled.model,
         materializer: compiled.materializer,
         only: new Set(file.sourceIDs),
         dotDirectory: true,
      });
   }
}

/**
 * The persist-leg sources this model reaches that a file under a
 * dot-directory of the package declares (`listPackageTree` lists no such
 * file), by file, not yet planned.
 */
function dotDirectoryFiles(
   args: CollectArgs,
): { href: string; sourceIDs: string[] }[] {
   const authorDef = modelDefOf(args.malloyModel);
   const contents = (authorDef.contents ?? {}) as Record<string, unknown>;
   const map = SourceMap.of(authorDef);
   const byFile = new Map<string, string[]>();
   for (const node of map.nodes()) {
      const at = splitSourceID(node.sourceID);
      if (!at || !at.url.startsWith("file:")) continue;
      let relative: string;
      try {
         relative = path.relative(args.packagePath, fileURLToPath(at.url));
      } catch {
         continue;
      }
      if (relative.startsWith("..") || path.isAbsolute(relative)) continue;
      const inDotDirectory = relative
         .split(path.sep)
         .slice(0, -1)
         .some((segment) => segment.startsWith("."));
      if (!inDotDirectory) continue;
      const def = node.def as Parameters<typeof tableOwnerOf>[0];
      if (tableOwnerOf(def, contents) !== "persist") continue;
      const ids = byFile.get(at.url) ?? [];
      if (!ids.includes(node.sourceID)) ids.push(node.sourceID);
      byFile.set(at.url, ids);
   }
   return [...byFile].map(([href, sourceIDs]) => ({ href, sourceIDs }));
}

/** One declaring file for {@link planPersistFile}: its compile and its path. */
interface PersistFile {
   href: string;
   modelPath: string;
   model: MalloyModel;
   materializer: ModelMaterializer;
   /** Only these sourceIDs (a dot-directory file's reached sources). */
   only?: ReadonlySet<string>;
   /** A dot-directory file: no string reads at plan, as v1 had none. */
   dotDirectory?: true;
}

/**
 * Record each source `file` declares that is served through another's
 * `#@ persist` table rather than planned: its chain declares `persist`
 * (Malloy's parse, so `#@ -persist` opts out), it owns no table
 * (`tableOwnerOf` is `none`), and a source the persist leg owns is reached
 * along its chain. Its effective freshness, short of the package layer, is
 * folded into that table's at projection ({@link foldServedThroughFreshness}).
 */
function recordServedThroughFreshness(
   parts: BuildPlanParts,
   file: PersistFile,
   authorDef: unknown,
   contents: Readonly<Record<string, unknown>>,
): void {
   for (const [name, object] of Object.entries(contents)) {
      const def = object as
         | { sourceID?: unknown; type?: unknown; annotations?: unknown }
         | undefined;
      if (!def || typeof def !== "object") continue;
      const sourceID = def.sourceID;
      if (typeof sourceID !== "string" || def.type === "query") continue;
      const at = splitSourceID(sourceID);
      if (!at || at.name !== name || !sameFile(at.url, file.href)) continue;
      if (file.only && !file.only.has(sourceID)) continue;
      let owner: string | undefined;
      try {
         if (tableOwnerOf(def as never, contents) !== "none") continue;
         const notes = new Annotations(
            (def.annotations ?? {}) as ConstructorParameters<
               typeof Annotations
            >[0],
         );
         if (!declares(notes, "@", "persist")) continue;
         owner = persistOwnerAlongChain(authorDef, sourceID);
      } catch {
         continue;
      }
      if (owner === undefined || owner === sourceID) continue;
      const source = persistSourceOf(file.model, sourceID);
      if (!source) continue;
      parts.servedThroughFreshness[sourceID] = {
         owner,
         freshness: resolveFreshness(source, null),
      };
   }
}

/**
 * Fold into each planned `#@ persist` table's freshness the declarations of
 * the sources served through it ({@link recordServedThroughFreshness}), each
 * completed by the package layer: the narrowest window and the fallback the
 * stamping rule picks ({@link narrowestFreshness}), so a run stamping the
 * table, a host stamping it from the plan, and the serve reading what was
 * stamped all hold it to the narrowest of every source it serves.
 */
function foldServedThroughFreshness(
   wireSources: Record<string, WirePersistSourcePlan>,
   served: Readonly<Record<string, ServedThroughFreshness>> | undefined,
   packageMaterialization: WirePackageMaterialization | null | undefined,
): void {
   const byOwner = new Map<string, DeclaredFreshness[]>();
   for (const { owner, freshness } of Object.values(served ?? {})) {
      if (!wireSources[owner]) continue;
      const pkg = packageMaterialization?.freshness;
      const window = freshness?.window ?? pkg?.window ?? undefined;
      const fallback =
         freshness?.fallback ??
         (isFreshnessFallback(pkg?.fallback) ? pkg?.fallback : undefined);
      // A source with no freshness still votes: as no fallback means, stale
      // answers live, so it can tighten the table's fallback, never loosen it.
      byOwner.set(owner, [
         ...(byOwner.get(owner) ?? []),
         {
            ...(window !== undefined ? { window } : {}),
            ...(fallback !== undefined ? { fallback } : {}),
         },
      ]);
   }
   for (const [owner, declared] of byOwner) {
      const source = wireSources[owner];
      const folded = narrowestFreshness([
         source.freshness as DeclaredFreshness | null | undefined,
         ...declared,
      ]);
      wireSources[owner] = { ...source, freshness: folded };
   }
}

/**
 * Give every planned source at one content address the one freshness its
 * table is stamped with: the narrowest of theirs, and the fallback the
 * stamping rule picks ({@link narrowestFreshness}, the rule a standalone
 * run's `declaredFreshnessIndex` applies). Two sources can share a table
 * (the same SQL in two files, or two names on it), and a host stamps from
 * the plan, so the plan carries the combination rather than each source's
 * own declaration, and the host and a standalone run stamp alike.
 */
function foldSharedAddressFreshness(
   wireSources: Record<string, WirePersistSourcePlan>,
): void {
   const byAddress = new Map<string, string[]>();
   for (const [id, source] of Object.entries(wireSources)) {
      byAddress.set(source.sourceEntityId, [
         ...(byAddress.get(source.sourceEntityId) ?? []),
         id,
      ]);
   }
   for (const ids of byAddress.values()) {
      if (ids.length < 2) continue;
      const folded = narrowestFreshness(
         ids.map(
            (id) =>
               wireSources[id].freshness as
                  | DeclaredFreshness
                  | null
                  | undefined,
         ),
      );
      for (const id of ids) {
         wireSources[id] = { ...wireSources[id], freshness: folded };
      }
   }
}

/** Plan the persist-leg sources of one declaring file into `parts`. */
async function planPersistFile(
   parts: BuildPlanParts,
   args: CollectArgs,
   file: PersistFile,
): Promise<void> {
   const authorDef = modelDefOf(file.model);
   const contents = (authorDef.contents ?? {}) as Record<string, unknown>;
   recordServedThroughFreshness(parts, file, authorDef, contents);
   const selection = selectPersistSources(
      contents,
      (url) => sameFile(url, file.href),
      file.modelPath,
   );
   for (const finding of selection.findings) {
      // Reported at debug: the finding is what an operator sees.
      if (finding.code === "persist-unparseable") {
         reportPlanDiagnostic(
            "debug",
            "persist_annotation_unparseable",
            "Persist annotation issue",
            {
               modelPath: file.modelPath,
               code: finding.code,
               severity: "error",
            },
         );
      }
      if (
         file.only &&
         finding.refused &&
         !file.only.has(finding.refused.sourceID)
      ) {
         continue;
      }
      addAnnotationFinding(parts, finding);
   }
   const map = SourceMap.of(authorDef);
   const owns = (id: string): "persist" | "materialize" | undefined => {
      const def = map.node(id)?.def as Parameters<typeof tableOwnerOf>[0];
      if (!def) return undefined;
      const owner = tableOwnerOf(def, contents);
      return owner === "persist" || owner === "materialize" ? owner : undefined;
   };
   const sources: PersistLegSource[] = [];
   for (const s of selection.selected) {
      if (file.only && !file.only.has(s.sourceID)) continue;
      if (parts.tables[s.sourceID]) continue;
      const author = persistSourceOf(file.model, s.sourceID);
      if (!author) {
         parts.omittedSources.push(
            ...omittedByID([s.sourceID], "persist_companion_failed"),
         );
         continue;
      }
      addPersistLineFindings(parts, author, file.modelPath);
      const inDestination = materializedInDestination(
         author,
         authorDef,
         map,
         s.sourceID,
      );
      sources.push({
         ...s,
         author,
         persistUpstreams: nearestPersistUpstreams(
            authorDef,
            s.sourceID,
            owns,
            (id) => inDestination.has(id),
         ),
      });
   }
   if (sources.length === 0) return;
   // Only a `#@ persist` upstream's notes are kept in the second compile: a
   // `#(materialize)` upstream is one in the source's own destination, whose
   // build there stacks on that table over the bound upstreams
   // (`chainBuildFiles`), reading no build SQL of the plan's.
   const upstreamDefs = new Map<string, Record<string, unknown>>();
   for (const id of sources.flatMap((s) => s.persistUpstreams)) {
      const def = map.node(id)?.def;
      if (def && owns(id) === "persist") {
         upstreamDefs.set(id, def as Record<string, unknown>);
      }
   }
   const { built, omitted } = await companionTargets({
      files: GeneratedFiles.over(args.getRuntime),
      href: file.href,
      modelDef: authorDef as { contents?: Record<string, unknown> },
      sources,
      upstreamDefs,
   });
   if (omitted.size > 0) {
      parts.omittedSources.push(
         ...omittedByID(omitted.keys(), "persist_companion_failed"),
      );
      reportPlanDiagnostic(
         "warn",
         "persist_companion_omitted",
         "A #@ persist companion left sources out of the plan",
         {
            modelPath: file.modelPath,
            count: omitted.size,
         },
      );
   }
   const planned = sources.filter((s) => built.has(s.sourceID));
   for (const s of planned) {
      attachBuildTarget(s.author, built.get(s.sourceID)!);
   }
   const plannedByID = new Map(planned.map((s) => [s.sourceID, s.author]));
   const deps = gateDepsFor(file.model, file.modelPath);
   for (const s of planned) {
      await recordPersistTable(parts, s.author, {
         ...file,
         authorDef,
         deps,
         plannedByID,
         stringReads: args.stringReads,
         inDestination: await persistOverMaterialized(parts, args, {
            file,
            authorDef,
            source: s,
            owns,
         }),
      });
   }
   parts.builds.push(...persistBuildsOf(planned, built));
}

/**
 * The `#(materialize)` sources a `storage=` `#@ persist` source's query
 * reaches whose tables are in its own destination: its build there stacks
 * on each, as a persisted view's does, so each is an upstream it is built
 * over, never one recomputed from raw. None for a source in its warehouse.
 */
function materializedInDestination(
   source: PersistSource,
   authorDef: ModelDef,
   map: SourceMap,
   sourceID: string,
): Set<string> {
   const destination = declaredStorage(source)?.trim();
   const query = (map.node(sourceID)?.def as { query?: unknown } | undefined)
      ?.query;
   if (!destination || !query) return new Set();
   return new Set(
      reachedUpstreams(query, authorDef, map)
         .filter((u) => u.materialize && u.storage === destination)
         .map((u) => u.sourceID),
   );
}

/** A planned persist source's line findings: unknown, retired and invalid keys. */
function addPersistLineFindings(
   parts: BuildPlanParts,
   source: PersistSource,
   modelPath: string,
): void {
   // Never lets the reader break the plan (mirrors deriveAnnotationFields).
   try {
      for (const finding of persistAnnotationFindings(
         source.annotations,
         source.name,
         modelPath,
         { incremental: isIncrementalSource(source) },
      )) {
         addAnnotationFinding(parts, finding);
      }
      for (const problem of persistDeclarationProblems(source.annotations)) {
         addAnnotationFinding(parts, {
            route: "@",
            tier: "malformed",
            code: PERSIST_INVALID_CODE,
            message: `#@ persist source "${source.name}" is invalid: ${problem}`,
            subject: source.name,
            model: modelPath,
         });
      }
   } catch (err) {
      reportPlanDiagnostic(
         "warn",
         "persist_annotations_unread",
         "Failed to read a persist source's annotations; planned without their findings",
         {
            modelPath,
            sourceID: source.sourceID,
            sourceName: source.name,
            code: errorCodeOf(err),
         },
      );
   }
}

/**
 * A `storage=` persist source's build over the `#(materialize)` tables in
 * its own destination that it reads, view-style: the text it compiles there
 * over their tables, proven at plan to build the planned table, or why it
 * cannot be (it is then refused, never built by recomputing them from raw).
 * Undefined for a source that reads no such table.
 */
async function persistOverMaterialized(
   parts: BuildPlanParts,
   args: CollectArgs,
   ctx: {
      file: PersistFile;
      authorDef: ModelDef;
      source: PersistLegSource;
      owns: (id: string) => "persist" | "materialize" | undefined;
   },
): Promise<StoredInDestination | { unusable: string } | undefined> {
   const { source, authorDef } = ctx;
   const destination = declaredStorage(source.author)?.trim();
   const upstreams = source.persistUpstreams.filter(
      (id) => ctx.owns(id) === "materialize",
   );
   if (!destination || upstreams.length === 0) return undefined;
   const map = SourceMap.of(authorDef);
   const materializePlans: Record<string, MaterializePlan> = {};
   for (const [id, table] of Object.entries(parts.tables)) {
      if (table.materialize) materializePlans[id] = table.materialize;
   }
   const compiled = await compilePersistOverStored({
      modelDef: authorDef,
      modelPath: ctx.file.modelPath,
      source: source.author,
      destination,
      upstreams: upstreams.map((id) => ({
         sourceID: id,
         name: map.node(id)?.name ?? id,
      })),
      ...(args.chainBuildText ? { chainBuildText: args.chainBuildText } : {}),
      ...(args.boundStorageColumns
         ? { boundStorageColumns: args.boundStorageColumns }
         : {}),
      materializePlans,
   });
   const why =
      "refused" in compiled
         ? compiled.refused
         : sameColumnsOverStandIn(compiled.source, source.author)
           ? undefined
           : "its build over them did not compile to the planned table (a Publisher bug worth reporting)";
   if (why === undefined && "stored" in compiled) return compiled.stored;
   const names = upstreams.map((id) => `'${map.node(id)?.name ?? id}'`);
   // refuseUncomparableStrings adds "a downstream is never built by
   // recomputing its upstreams from raw".
   return {
      unusable:
         `its upstream${names.length === 1 ? "" : "s"} ${names.join(", ")} ` +
         `${names.length === 1 ? "is a #(materialize) table" : "are #(materialize) tables"} ` +
         `in its storage= destination '${destination}', which this ` +
         `#@ persist source is not yet built over: ${why}`,
   };
}

/** Record one planned persist source's table: its facts, read off the author's source. */
async function recordPersistTable(
   parts: BuildPlanParts,
   source: PersistSource,
   ctx: PersistFile & {
      authorDef: ModelDef;
      deps: GateClassificationDeps;
      plannedByID: ReadonlyMap<string, PersistSource>;
      stringReads: StringReadsPorts | undefined;
      /** Its build over `#(materialize)` tables in its destination, if any. */
      inDestination?: StoredInDestination | { unusable: string };
   },
): Promise<void> {
   const sourceID = source.sourceID;
   const stringReads = ctx.dotDirectory
      ? undefined
      : await chainedStringReads(
           source,
           ctx.authorDef,
           ctx.materializer,
           ctx.stringReads,
           parts.stringCapabilityReads,
           ctx.plannedByID,
        );
   const inDestination = ctx.inDestination;
   parts.tables[sourceID] = {
      kind: "persist",
      ...(stringReads ? { stringReads } : {}),
      ...(inDestination && "unusable" in inDestination
         ? { unusableUpstream: inDestination.unusable }
         : {}),
      ...(inDestination && !("unusable" in inDestination)
         ? { storedInDestination: inDestination }
         : {}),
      ...plannedFacts(source, ctx.modelPath),
      gate: await classifyPersistSourceGate(
         source,
         ctx.authorDef,
         ctx.materializer,
         ctx.deps,
         ctx.modelPath,
      ),
   };
}

/**
 * The builds of one file's planned persist sources, one per connection:
 * each source, upstreams first, with an edge to each nearest persisted
 * upstream; an unkeyable source reads nothing, as Malloy reports one.
 */
function persistBuildsOf(
   planned: readonly PersistLegSource[],
   built: ReadonlyMap<string, { target: BuildTarget } | { unkeyable: string }>,
): SourceBuild[] {
   const byConnection = new Map<string, PersistLegSource[]>();
   for (const s of planned) {
      const list = byConnection.get(s.author.connectionName) ?? [];
      list.push(s);
      byConnection.set(s.author.connectionName, list);
   }
   return [...byConnection].map(([connectionName, list]) => {
      const local = new Set(list.map((s) => s.sourceID));
      const order: string[] = [];
      const placed = new Set<string>();
      const place = (s: PersistLegSource, depth = 0): void => {
         if (placed.has(s.sourceID) || depth > 64) return;
         for (const id of s.persistUpstreams) {
            const up = list.find((x) => x.sourceID === id);
            if (up && local.has(id)) place(up, depth + 1);
         }
         placed.add(s.sourceID);
         order.push(s.sourceID);
      };
      for (const s of list) place(s);
      const dependsOn: Record<string, string[]> = {};
      for (const s of list) {
         dependsOn[s.sourceID] =
            "target" in (built.get(s.sourceID) ?? {})
               ? [...s.persistUpstreams]
               : [];
      }
      return { connectionName, order, dependsOn };
   });
}

/**
 * The tables a model's generated companions plan: `#(materialize)` sources,
 * `#@ persist` views and named queries, and rollups. Before the v1
 * walk's early returns: the author's model needs no persistence flag, since
 * each generated companion carries it.
 */
async function collectGeneratedTables(
   parts: BuildPlanParts,
   args: CollectArgs,
): Promise<void> {
   const {
      modelPath,
      packagePath,
      materializer,
      malloyModel,
      getRuntime,
      keyCheckCompilers,
      crossFileCompanions,
      chainBuildText,
      boundStorageColumns,
   } = args;
   // The model's own load-failure lines, read off the author's model as the
   // load reads them (annotationNearMisses).
   {
      const authorDef = modelDefOf(malloyModel);
      parts.modelGateLines.nearMiss.push(
         ...nearMissGateLines(
            modelPath,
            annotationNearMisses(authoredNotes(authorDef)),
         ),
      );
      // An unquoted or unsafe `#@ persist name=`, read from the raw text, the
      // ground truth for quoting, as the load reads it. A text that cannot be
      // read adds nothing: the load reads it itself, and the plan's own
      // finding still refuses an unsafe name (an unquoted one plans nothing).
      const text = await GeneratedFiles.over(getRuntime)
         .readIfAny(pathToFileURL(path.join(packagePath, modelPath)))
         .catch(() => undefined);
      if (text !== undefined) {
         parts.modelGateLines.nameProblems.push(
            ...persistNameProblems(text, modelPath),
         );
      }
   }
   // `#@ persist` on a named query: its key findings. A query needs no
   // persistence flag.
   collectPersistQueryFindings(parts, {
      modelPath,
      packagePath,
      malloyModel,
   });
   // Each leg is contained: its throw costs its own sources in this file.
   // The view and rollup legs read the materialize leg's stored bases, so
   // when it fails they are left out too, rather than planned as though
   // nothing were stored (which would build them from raw).
   const modelHref = authorModelHref(args);
   const leg = <T>(
      kind: "materialize" | "persisted_view" | "rollup",
      file: string,
      run: () => Promise<T>,
   ) =>
      runContainedLeg(
         parts,
         {
            kind,
            file,
            caches: [crossFileCompanions, keyCheckCompilers].filter(
               (c): c is Map<string, never> => c !== undefined,
            ),
         },
         run,
      );
   const viewFile = persistedViewCompanionHref(modelHref);
   const rollupFile =
      rollupCompanionURLOf(modelHref)?.href ??
      `${modelHref}${ROLLUP_COMPANION_SUFFIX}`;
   let materialized: MaterializedBases | undefined;
   {
      const mat = await leg("materialize", modelHref, () =>
         collectGeneratedMaterialize(parts, {
            modelPath,
            packagePath,
            getRuntime,
            malloyModel,
            materializer,
            keyCheckCompilers,
            crossFileCompanions,
            ...(args.boundTableContract
               ? { boundTableContract: args.boundTableContract }
               : {}),
         }),
      );
      recordLegOutcome(parts, mat, modelPath);
      if (!mat.ok) {
         omitAfterMaterializeFailure(parts, {
            viewFile,
            rollupFile,
            modelFile: path.resolve(packagePath, modelPath),
            crossFileCompanions,
         });
         return;
      }
      materialized = mat.value;
      // `#@ persist` on a view, under the same switch.
      const views = await leg("persisted_view", viewFile, () =>
         collectGeneratedPersistedViews(parts, {
            modelPath,
            packagePath,
            getRuntime,
            malloyModel,
            materializer,
            ...(materialized ? { materialized } : {}),
            ...(chainBuildText ? { chainBuildText } : {}),
            ...(boundStorageColumns ? { boundStorageColumns } : {}),
            ...(args.stringReads ? { stringReads: args.stringReads } : {}),
         }),
      );
      recordLegOutcome(parts, views, modelPath);
   }
   // Rollups: `#(rollup)`, and v1 `#@ preaggregate` lines read as their
   // declarations. A model declaring only rollups needs no persistence flag.
   const rollups = await leg("rollup", rollupFile, () =>
      collectGeneratedRollups(parts, {
         modelPath,
         packagePath,
         getRuntime,
         modelDef: modelDefOf(malloyModel),
         materialized,
         materializer,
         ...(args.stringReads ? { stringReads: args.stringReads } : {}),
         ...(chainBuildText ? { chainBuildText } : {}),
         ...(boundStorageColumns ? { boundStorageColumns } : {}),
      }),
   );
   recordLegOutcome(parts, rollups, modelPath);
}

/**
 * Project the compiled plan into the trimmed wire BuildPlan; `sourceNames`,
 * when given, keeps only the sources of those names.
 */
export function deriveBuildPlan(
   compiled: Pick<
      CompiledBuildPlan,
      | "builds"
      | "tables"
      | "connectionDigests"
      | "connectionTypes"
      | "omittedSources"
      | "tableFolds"
      | "upstreamSchemas"
      | "servedThroughFreshness"
   > & { addresses: PlanAddresses },
   packageMaterialization?: WirePackageMaterialization | null,
   verdicts: ReadonlyMap<string, TableVerdict> = planVerdicts(compiled),
): BuildPlan {
   const { builds, tables } = compiled;

   // One level holding every source with every table it reads. A host walks
   // these edges for a rerun's upstream closure, freshness inheritance and
   // lineage, so none may be left out.
   const wireGraphs: WireBuildGraph[] = builds.map((build) => ({
      connectionName: build.connectionName,
      nodes: [
         build.order.map((sourceID) => ({
            sourceID,
            dependsOn: build.dependsOn[sourceID] ?? [],
         })),
      ],
   }));

   const wireSources: Record<string, WirePersistSourcePlan> = {};
   const refusedSources: Record<string, WireRefusedSource> = {};
   const omitted: Omission[] = [...(compiled.omittedSources ?? [])];
   for (const [sourceID, table] of Object.entries(tables)) {
      const { source } = table;
      // One unreadable source must not cost the package its plan: addressing
      // throws for a database source referencing a given with no default, and
      // an escaping throw would drop EVERY database binding for the package.
      try {
         const decided = verdicts.get(sourceID)!.wire;
         if ("failed" in decided) throw decided.failed;
         if (decided.refused) {
            // Its declared freshness, so the package's schedule rule reads a
            // refused source's window as it reads a planned one's.
            const freshness = resolveFreshness(
               source,
               packageMaterialization,
               table.rollup?.freshness,
            );
            refusedSources[sourceID] = {
               ...decided.refused,
               ...(freshness ? { freshness } : {}),
            };
         }
         if (!decided.inPlan) continue;
         wireSources[sourceID] = wireSourceOf(
            table,
            decided.annotationFields,
            planAddressOf(compiled, sourceID),
            packageMaterialization,
            compiled.upstreamSchemas,
         );
      } catch (err) {
         // Reported, so a host does not read the source's absence as its
         // leaving the plan; by a code, never the message, which may quote SQL.
         // A gate failing with an error (not a refusal) is told apart from the
         // rest of the projection.
         // A source withheld for an address shared across connections says
         // so, so a host can refuse and unbind what it holds at the address.
         const code = errorCodeOf(err);
         const reason: OmittedSourceReason = isUnkeyable(source)
            ? "unkeyable"
            : code === "address_shared_across_connections" ||
                code === "upstream_address_shared_across_connections"
              ? code
              : err instanceof EligibilityCheckFailed
                ? "eligibility_check_failed"
                : "projection_failed";
         reportPlanDiagnostic(
            "warn",
            "persist_projection_failed",
            "Failed to project a persist source into the build plan",
            {
               sourceID,
               sourceName: source.name,
               reason,
               code: errorCodeOf(err),
            },
         );
         omitted.push({ sourceID, reason });
      }
   }

   foldServedThroughFreshness(
      wireSources,
      compiled.servedThroughFreshness,
      packageMaterialization,
   );
   refuseDatabaseTablesSharedWithARefusal(
      compiled,
      verdicts,
      wireSources,
      refusedSources,
   );
   foldSharedAddressFreshness(wireSources);

   return {
      graphs: wireGraphs,
      sources: wireSources,
      refusedSources,
      ...finalizeOmissions(omitted, new Set(Object.keys(wireSources))),
   };
}

/**
 * One planned table's wire entry. `origin`/`preaggregate`: a synthesized
 * rollup is mechanically an ordinary persist source, so the plan is the only
 * place its provenance, grain and measures are visible.
 */
function wireSourceOf(
   table: TablePlan,
   annotationFields: Record<string, string>,
   sourceEntityId: string,
   packageMaterialization: WirePackageMaterialization | null | undefined,
   upstreamSchemaReadings: UpstreamSchemaReadings | undefined,
): WirePersistSourcePlan {
   const { source, rollup, modelPath } = table;
   return {
      name: source.name,
      sourceID: source.sourceID,
      connectionName: source.connectionName,
      dialect: source.dialectName,
      origin: originOfTable(table.kind, source.sourceID),
      preaggregate: rollup
         ? {
              baseSourceName: rollup.baseSourceName,
              grainDimensions: rollup.grainDimensions,
              measures: rollup.measures.map((m) => m.name),
           }
         : null,
      sourceEntityId,
      sql: addressSQL(source),
      // Verbatim; the resolved declaration is deliberately not a wire field
      // (see resolveIncrementalDeclaration).
      refresh: annotationFields.refresh ?? null,
      freshness: resolveFreshness(
         source,
         packageMaterialization,
         rollup?.freshness,
      ),
      queryMetadata: resolveQueryMetadata(source, packageMaterialization),
      columns: deriveColumns(source),
      // Omitted, never partial, when the tables cannot be known.
      ...readsOf(source),
      // The readings its address folds in; absent with `reads`.
      ...upstreamSchemasFieldOf(source, upstreamSchemaReadings),
      // Resolved, not passed through; a source failing either is in
      // `refusedSources` instead.
      ...planDynamicFields(source),
      annotationFields,
      modelPath,
      // An extract's table is never live. No table this plan holds is one
      // (extracts are bound at load, not yet planned), so none is marked.
      ...neverLiveField(false),
   };
}

/** The plan's `upstreamSchemas` for one source; {} when it folds none. */
function upstreamSchemasFieldOf(
   source: PersistSource,
   readings: UpstreamSchemaReadings | undefined,
): Pick<WirePersistSourcePlan, "upstreamSchemas"> {
   const upstreamSchemas = upstreamSchemasOfSource(source, readings);
   return upstreamSchemas ? { upstreamSchemas } : {};
}

/** The plan's `reads` for one source; {} when they cannot be known. */
function readsOf(source: PersistSource): { reads?: WireTableRead[] } {
   const reads = sourceReads(source);
   return reads === undefined ? {} : { reads };
}

/**
 * Move to `refusedSources` each planned v1 database source whose table another
 * source the database gate refuses shares (one content address: identical
 * SQL, different gates). A database table is served by its address, and the
 * bind refuses an address any source on it is refused for
 * (collectDatabaseSourceEligibility), as the build does
 * (instructed_build.ts, databaseRefusalOn): such a table would be built for
 * nothing. The plan says so, with the sibling's reason, in sourceID order.
 */
function refuseDatabaseTablesSharedWithARefusal(
   compiled: Pick<
      CompiledBuildPlan,
      "tables" | "connectionDigests" | "tableFolds"
   > & { addresses: PlanAddresses },
   verdicts: ReadonlyMap<string, TableVerdict>,
   wireSources: Record<string, WirePersistSourcePlan>,
   refusedSources: Record<string, WireRefusedSource>,
): void {
   const { tables } = compiled;
   // v1 `#@ persist` sources only: a `#(materialize)` source's table is
   // addressed by its generated build (the plan's `targets`), which this
   // projection does not see, and the bind keys it the same way.
   const v1 = (id: string) => !tables[id]?.materialize;
   const database = Object.entries(wireSources).filter(
      ([id, s]) =>
         !isRollupOrigin(s.origin) && !s.annotationFields?.storage && v1(id),
   );
   if (database.length === 0) return;
   const refusals = databaseRefusalsByAddress(
      compiled,
      verdicts,
      (id) => !tables[id].rollup && v1(id),
   );
   for (const [sourceID, planned] of database) {
      const sibling = refusals
         .get(planned.sourceEntityId)
         ?.find((r) => r.sourceID !== sourceID);
      if (!sibling) continue;
      delete wireSources[sourceID];
      refusedSources[sourceID] = {
         name: planned.name,
         sourceID: planned.sourceID,
         modelPath: tables[sourceID]?.modelPath,
         tier: "database",
         reason: (sibling.reason ?? "authorize") as WireRefusedSource["reason"],
         ...(planned.freshness ? { freshness: planned.freshness } : {}),
         message:
            `'${planned.name}' is not built: it shares its table with ` +
            `'${sibling.name}', which the eligibility gate refuses for a ` +
            `database build, and a database table is served to every ` +
            `source on it. ${sibling.message}`,
      };
   }
}

/**
 * Move each valid declaration a finding refused (an `unservable` finding
 * with its refusal record) into the plan's `refusedSources`, counted once,
 * so every declaration that is not built is one record whatever its
 * mechanism; the findings keep the rest. A package whose every declaration
 * is refused still has a plan, so its refusals are read.
 */
export function projectRefusals(
   plan: BuildPlan | null,
   findings: readonly PackageAnnotationFinding[],
   counts: EligibilityRefusals = {},
): {
   plan: BuildPlan | null;
   annotationFindings: PackageAnnotationFinding[];
   refusalNotices: RefusalNotices;
} {
   const kept: PackageAnnotationFinding[] = [];
   const refusedSources: Record<string, WireRefusedSource> = {
      ...(plan?.refusedSources ?? {}),
   };
   const refusalNotices: RefusalNotices = {};
   let moved = false;
   for (const finding of findings) {
      const key = finding.refused;
      if (finding.tier !== "unservable" || key === undefined) {
         kept.push(finding);
         continue;
      }
      moved = true;
      if (refusedSources[key.sourceID]) continue;
      refusedSources[key.sourceID] = {
         name: key.name,
         sourceID: key.sourceID,
         ...(finding.model ? { modelPath: finding.model } : {}),
         tier: key.tier,
         reason: key.reason,
         message: finding.rewrite
            ? `${finding.message}; ${finding.rewrite}`
            : finding.message,
      };
      refusalNotices[key.sourceID] = {
         code: finding.code,
         ...(finding.subject !== undefined ? { subject: finding.subject } : {}),
         // Its warning line names where, as an extract finding's does.
         ...(finding.code === EXTRACT_READER_STORED_CODE && finding.at
            ? { line: finding.at.range.start.line + 1 }
            : {}),
         ...(key.origin ? { origin: key.origin } : {}),
      };
      countRefusal(counts, key.reason);
   }
   if (!moved) return { plan, annotationFindings: kept, refusalNotices };
   return {
      plan: { ...(plan ?? { graphs: [], sources: {} }), refusedSources },
      annotationFindings: kept,
      refusalNotices,
   };
}

/**
 * The plan's `connectionTypes` and `proxiedConnections`: each connection's
 * configured type, and, when its caller asked to plan proxies as the host,
 * each proxy whose host named its type recorded as that type and listed as
 * proxied. A proxy whose host named no type keeps `publisher` and plans as a
 * proxy (refused).
 */
export function connectionTypesOf(ctx: {
   connections: Map<string, MalloyConnection>;
   planProxiesAsHost?: boolean;
}): { connectionTypes: Record<string, string>; proxiedConnections?: string[] } {
   const connectionTypes = resolveConnectionTypes(ctx.connections);
   if (!ctx.planProxiesAsHost) return { connectionTypes };
   const host = resolveRemoteConnectionTypes(ctx.connections);
   const proxied = Object.keys(host).sort();
   if (proxied.length === 0) return { connectionTypes };
   return {
      connectionTypes: { ...connectionTypes, ...host },
      proxiedConnections: proxied,
   };
}

/**
 * A package's collected parts as its compiled build plan, the one tail of
 * both plan paths (compilePackageBuildPlan on the main thread, and the load
 * worker): each author `name=` its own table, decided over every source
 * before any is refused, and every address once, then the sources refused
 * alone, in one order: a `name=` the readable name would rewrite
 * ({@link refuseRewrittenNames}, invalid), an author collision
 * ({@link refuseCollidingMaterialize}, invalid whatever else is wrong with
 * the source), then a valid incremental declaration this deployment cannot
 * honour.
 */
export function finishBuildPlan(
   parts: BuildPlanParts,
   ctx: {
      connectionDigests: Record<string, string>;
      /** See {@link CompiledBuildPlan.upstreamSchemas}; absent, none read. */
      upstreamSchemas?: UpstreamSchemaReadings;
      /**
       * Whether each database table's container exists
       * ({@link refuseMissingContainers}); absent, none is checked.
       */
      targetContainers?: TargetContainerReadings;
      connections: Map<string, MalloyConnection>;
      /** The package names its tables per version (`scope: "version"`). */
      versionScoped: boolean;
      /**
       * The stored sources over extract readers the package's extract scan
       * found ({@link refuseExtractReaderStored}); none when absent.
       */
      extractReaderStored?: readonly ExtractReaderStoredSource[];
      keyCheckCompilers?: ReadonlyMap<string, KeyCheckCompiler>;
      /**
       * Refuse author collisions only, keeping a source whose valid
       * incremental declaration this deployment cannot honour. For a spec
       * that plans incremental machinery on DuckDB, which no load or run does.
       */
      keepIncrementalUnbuildable?: boolean;
      /**
       * Plan each `publisher` proxy as the host connection it stands for
       * ({@link CompiledBuildPlan.proxiedConnections}). Set by the caller
       * for simulated materialization of an unversioned package; read
       * nowhere else, since plan/ reads no setting.
       */
      planProxiesAsHost?: boolean;
   },
): FinishedBuildPlan {
   const kept = withoutFailedPersistLegSources(parts);
   const plan = {
      ...(ctx.versionScoped ? { versionScoped: true } : {}),
      ...kept,
      // A downstream's edges to the tables it is computed from, which its
      // companion's own targets do not name, and a `#(materialize)` table's
      // to each persisted table its build reads that Malloy's targets drop.
      builds: withReadEdges(
         kept.builds,
         kept.tables,
         (table, upstreamID, reads) =>
            buildReadsTable(
               {
                  tables: kept.tables,
                  connectionDigests: ctx.connectionDigests,
                  upstreamSchemas: ctx.upstreamSchemas,
               },
               table,
               upstreamID,
               reads,
            ),
      ),
      connectionDigests: ctx.connectionDigests,
      ...(ctx.upstreamSchemas ? { upstreamSchemas: ctx.upstreamSchemas } : {}),
      ...connectionTypesOf(ctx),
      managedConnections: resolveManagedConnections(ctx.connections),
      connections: ctx.connections,
      ...(ctx.keyCheckCompilers && ctx.keyCheckCompilers.size > 0
         ? { keyCheckCompilers: ctx.keyCheckCompilers }
         : {}),
   };
   // Each `storage=` source's stored columns read as its build writes them.
   const tableFolds = foldDistinctTableNames(plan, storedColumnNames);
   // A failed `#@ persist` leg's sources left the plan, but the compiler
   // still keys them: they count toward a key's connections.
   const alsoKeyed = Object.fromEntries(
      Object.entries(parts.tables).filter(([id]) => !(id in kept.tables)),
   );
   const full = {
      ...plan,
      tableFolds,
      addresses: planAddresses({ ...plan, tableFolds, alsoKeyed }),
   };
   const refused = refuseExtractReaderStored(
      refuseCollidingMaterialize(refuseRewrittenNames(full)),
      ctx.extractReaderStored ?? [],
   );
   const known = refuseMissingContainers(
      refuseUpstreamUnread(refused),
      ctx.targetContainers,
   );
   return refuseOverMissingUpstreams(
      refuseUncomparableStrings(
         refuseAcrossPlacements(
            ctx.keepIncrementalUnbuildable
               ? known
               : refuseIncrementalUnbuildable(known),
         ),
      ),
      // Every table and edge before any refusal dropped one, so a
      // downstream of a source refused above still names it.
      full,
   );
}

/**
 * Refuse, as `upstream_table_unusable`, each table whose build reads an
 * upstream's table it cannot read where it is built ({@link
 * placementReason}): a warehouse table over a `storage=` table, or a
 * `storage=` table over one in another destination. Read from the build
 * graph's edges, once, so a run never finds out; the refusal names the
 * upstream and both placements.
 */
function refuseAcrossPlacements<
   T extends Omit<FinishedBuildPlan, "connections">,
>(compiled: T): T {
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
   for (const build of compiled.builds) {
      for (const [sourceID, reads] of Object.entries(build.dependsOn)) {
         const table = compiled.tables[sourceID];
         if (!table || dropped.has(sourceID)) continue;
         const placed = declaredStorage(table.source)?.trim() || undefined;
         for (const upstreamID of reads) {
            const upstream = compiled.tables[upstreamID];
            if (!upstream) continue;
            // An extension table reads its parent in another destination
            // with that destination attached read-only (its plan's mode).
            const over = table.materialize?.buildsOver;
            if (
               over?.mode.tier === "across_destinations" &&
               over.sourceID === upstreamID
            ) {
               continue;
            }
            const why = placementReason(placed, {
               name: upstream.source.name,
               storage: declaredStorage(upstream.source)?.trim() || undefined,
            });
            if (why === undefined) continue;
            // A persisted source's edge may be a join only its read applies
            // (declared in its `extend`): refused only when its build reads
            // the upstream's table. A view's or rollup's edges are what its
            // definition reads.
            if (
               (table.kind === "persist" || table.kind === "materialize") &&
               !buildReadsTable(compiled, table, upstreamID)
            ) {
               continue;
            }
            dropped.add(sourceID);
            findings.push(
               notBuiltFinding(
                  compiled,
                  sourceID,
                  UPSTREAM_TABLE_UNUSABLE_REASON,
                  why,
               ),
            );
            break;
         }
      }
   }
   return dropped.size === 0
      ? compiled
      : withoutSources(compiled, findings, dropped);
}

/**
 * Refuse, as `upstream_table_unusable`, each `storage=` table built over its
 * upstreams' stored tables whose compared strings the plan refused
 * (`TablePlan.stringReads`): they could not be read, or a bound upstream
 * table records a column compared otherwise than the build needs, so the
 * destination, byte-exact, would write other rows than live computes.
 * Decided here, from the recorded contracts and the build's query, so a run
 * never probes a collation.
 */
function refuseUncomparableStrings<
   T extends Omit<FinishedBuildPlan, "connections">,
>(compiled: T): T {
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
   const edges = edgesBySourceID(compiled.builds);
   for (const [sourceID, table] of Object.entries(compiled.tables)) {
      const reads = table.stringReads;
      // A persisted source stacks only when its build reads the table of
      // an upstream in its own destination (a join only its read applies,
      // or a warehouse upstream its build reads there, does not).
      const placed = declaredStorage(table.source)?.trim() || undefined;
      const stacks =
         table.kind !== "persist" ||
         (edges.get(sourceID) ?? []).some((id) => {
            const upstream = compiled.tables[id];
            return (
               upstream !== undefined &&
               placed !== undefined &&
               declaredStorage(upstream.source)?.trim() === placed &&
               buildReadsTable(compiled, table, id)
            );
         });
      // Judged from a pair-table parent's bound contract: applied by the
      // run, which refuses it unless it rebuilds the parent first
      // (instructed_build.ts, `assertPairLeafKeysOfParent`).
      // A string refusal ends in what the author can do, so the rule that
      // rules out recomputing comes first; any other reason ends with it.
      const unusable = table.unusableUnlessParentRebuilt
         ? undefined
         : table.unusableUpstream;
      const why =
         unusable !== undefined
            ? `${unusable}; ${NEVER_RECOMPUTED}`
            : stacks && reads !== undefined && "refused" in reads
              ? `${NEVER_RECOMPUTED}, and ` +
                (reads.unstored
                   ? reads.refused
                   : `its storage= destination compares strings ` +
                     `byte-exact: ${reads.refused}`)
              : undefined;
      if (why === undefined) continue;
      dropped.add(sourceID);
      findings.push(
         notBuiltFinding(
            compiled,
            sourceID,
            UPSTREAM_TABLE_UNUSABLE_REASON,
            why,
         ),
      );
   }
   return dropped.size === 0
      ? compiled
      : withoutSources(compiled, findings, dropped);
}

/** Why a downstream refused over its upstreams' tables is not built otherwise. */
const NEVER_RECOMPUTED =
   "a downstream is never built by recomputing its upstreams from raw";

/** Each planned table's compiler key by sourceID, cached per tables record. */
const twinCompilerKeys = new WeakMap<object, Map<string, string | undefined>>();

/**
 * Whether a same-SQL twin of the upstream at `upstreamID` (one compiler key,
 * another place), which `table`'s definition also reaches, is placed where
 * `table` builds while that upstream is not. The render cannot tell twins
 * apart, since they share the key, but a run fills the key only with a source
 * the build reaches, and never hands a warehouse build a `storage=` table
 * (`manifestForCompiler`, run/source_build.ts), so the build reads the twin's
 * table, never the upstream's. A twin the build does not reach never fills
 * the key: a warehouse source over a `storage=` source alone is refused.
 */
function twinPlacedWhereBuilt(
   tables: Readonly<
      Record<string, Pick<TablePlan, "source" | "target"> | undefined>
   >,
   table: Pick<TablePlan, "source">,
   upstreamID: string,
): boolean {
   try {
      const placementOf = (source: PersistSource) =>
         declaredStorage(source)?.trim() || undefined;
      const upstream = tables[upstreamID]!;
      const here = placementOf(table.source);
      if (placementOf(upstream.source) === here) return false;
      let keys = twinCompilerKeys.get(tables);
      if (!keys) {
         keys = new Map();
         twinCompilerKeys.set(tables, keys);
      }
      const keyOf = (id: string): string | undefined => {
         if (!keys.has(id)) {
            const t = tables[id];
            let key: string | undefined;
            try {
               key = t ? compilerBuildId(t.source, t.target) : undefined;
            } catch {
               key = undefined;
            }
            keys.set(id, key);
         }
         return keys.get(id);
      };
      const key = keyOf(upstreamID);
      if (key === undefined) return false;
      const twins = Object.entries(tables).filter(
         ([id, twin]) =>
            id !== upstreamID &&
            twin !== undefined &&
            placementOf(twin.source) === here &&
            keyOf(id) === key,
      );
      if (twins.length === 0) return false;
      const { reached } = tableReadsOf(table.source);
      return reached !== undefined && twins.some(([id]) => reached.has(id));
   } catch {
      return false;
   }
}

/**
 * Whether `table`'s build SQL reads the table of the planned upstream at
 * `upstreamID`, rendered with that upstream's table in its manifest. A
 * render that fails reads it (fail closed); an upstream whose same-SQL twin
 * is placed where `table` builds, while it is not, is never read
 * ({@link twinPlacedWhereBuilt}). A persisted source's edge may be
 * a join only its read applies, which its build never reads: the plan's
 * refusals and simulation's prediction (simulated_build.ts) both ask this.
 */
export function buildReadsTable(
   compiled: Pick<
      Omit<FinishedBuildPlan, "connections">,
      "tables" | "connectionDigests"
   > &
      Partial<
         Pick<
            Omit<FinishedBuildPlan, "connections">,
            "tableFolds" | "upstreamSchemas"
         >
      >,
   table: Pick<
      Omit<FinishedBuildPlan, "connections">["tables"][string],
      "source" | "target"
   >,
   upstreamID: string,
   /**
    * Upstreams whose tables the manifest also holds, under another name: a
    * build that stacks on one of them reads it, not `upstreamID`'s table
    * beneath it.
    */
   alongside: readonly string[] = [],
): boolean {
   const upstream = compiled.tables[upstreamID];
   if (!upstream) return false;
   if (twinPlacedWhereBuilt(compiled.tables, table, upstreamID)) return false;
   const probe = "publisher_placement_probe";
   try {
      const manifest = new Manifest();
      const enter = (id: string, tableName: string) => {
         const entered = compiled.tables[id];
         if (!entered) return;
         manifest.update(
            computeSourceEntityId(
               entered.source,
               compiled.connectionDigests,
               entered.target,
               compiled.tableFolds,
               compiled.upstreamSchemas,
            ),
            { tableName },
         );
         manifest.update(compilerBuildId(entered.source, entered.target), {
            tableName,
         });
      };
      for (const id of alongside) {
         if (id !== upstreamID) enter(id, "publisher_placement_alongside");
      }
      enter(upstreamID, probe);
      return readsTable(
         buildSQLOf(table.source, manifest.buildManifest, table.target),
         probe,
      );
   } catch {
      return true;
   }
}

/**
 * Refuse, as `upstream_table_unusable`, each downstream planned to build over
 * an upstream's table whose upstream is not planned, or is refused (a
 * persisted view or query, or a rollup, over its `overStoredBase`; a
 * persisted source whose build reads a refused upstream's table, including
 * one a refusal above dropped from the plan, read in `full`, the plan before
 * those refusals): the upstream's declaration is read from its notes, but it
 * has no table to read, and a downstream is never built by recomputing its
 * upstream from raw. Repeated until nothing more is refused, so a downstream
 * of a refused downstream is refused too. Decided here, once every table and
 * its eligibility is known, so a run never finds out.
 */
function refuseOverMissingUpstreams<
   T extends Omit<FinishedBuildPlan, "connections">,
>(compiled: T, full: Omit<FinishedBuildPlan, "connections"> = compiled): T {
   const verdicts = planVerdicts(compiled);
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
   // A persisted source's upstreams: the tables its build reads, as the
   // plan before any refusal had them.
   const edges = edgesBySourceID(full.builds);
   // Refused by this pass or one above: in `full` but no longer planned.
   const gone = (id: string) =>
      dropped.has(id) ||
      (compiled.tables[id] === undefined && full.tables[id] !== undefined);
   // Planned nowhere because planning it failed: its leg's omission names it
   // or its file, and an edge to it is an edge to a table no build writes.
   const omitted = omittedIn(full.omittedSources ?? []);
   const failedUpstream = (id: string) =>
      full.tables[id] === undefined && omitted(id);
   let changed = true;
   while (changed) {
      changed = false;
      for (const [sourceID, table] of Object.entries(compiled.tables)) {
         if (dropped.has(sourceID)) continue;
         const upstreamIDs =
            table.kind === "view" || table.kind === "rollup"
               ? (table.overStoredBase?.upstreamSourceIDs ?? [])
               : (edges.get(sourceID) ?? []).filter((id) => {
                    if (failedUpstream(id)) return true;
                    const wire = verdicts.get(id)?.wire;
                    const refused =
                       gone(id) ||
                       (wire !== undefined &&
                          ("failed" in wire || wire.refused !== undefined));
                    return refused && buildReadsTable(full, table, id);
                 });
         for (const upstreamID of upstreamIDs) {
            const upstream = full.tables[upstreamID];
            const verdict = verdicts.get(upstreamID)?.wire;
            const refusedHere = [
               ...findings,
               ...(compiled.annotationFindings ?? []),
            ]
               .map(
                  (f) =>
                     (f as { refused?: { sourceID: string; reason: string } })
                        .refused,
               )
               .find((r) => r?.sourceID === upstreamID);
            const why =
               upstream === undefined
                  ? "it is not planned, so it has no table"
                  : refusedHere
                    ? `it is refused (${refusedHere.reason})`
                    : verdict === undefined || "failed" in verdict
                      ? "it could not be planned"
                      : verdict.refused
                        ? `it is refused (${verdict.refused.reason}: ${verdict.refused.message})`
                        : undefined;
            if (why === undefined) continue;
            const name =
               upstream?.source.name ??
               splitSourceID(upstreamID)?.name ??
               upstreamID;
            dropped.add(sourceID);
            changed = true;
            findings.push(
               notBuiltFinding(
                  compiled,
                  sourceID,
                  UPSTREAM_TABLE_UNUSABLE_REASON,
                  `its upstream '${name}' declares a persisted table, but ${why}, ` +
                     "and a downstream is never built by recomputing its " +
                     "upstream from raw",
               ),
            );
            break;
         }
      }
   }
   return dropped.size === 0
      ? compiled
      : withoutSources(compiled, findings, dropped);
}

/**
 * Whether `sourceID` is named by an omission: by itself, or by the file it is
 * declared in (`omittedFiles`); with `reason`, only an omission for it.
 */
function omittedIn(
   omissions: readonly Omission[],
   reason?: string,
): (sourceID: string) => boolean {
   const ids = new Set<string>();
   const files = new Set<string>();
   for (const o of omissions) {
      if (reason !== undefined && o.reason !== reason) continue;
      if ("sourceID" in o) ids.add(o.sourceID);
      else files.add(o.file);
   }
   return (sourceID) => {
      if (ids.has(sourceID)) return true;
      const url = splitSourceID(sourceID)?.url;
      return url !== undefined && files.has(url);
   };
}

/**
 * `parts` less every `persist` table whose declaring file's `#@ persist` leg
 * failed (`persist_companion_failed`): another model that imports the file
 * walks those sources again, but without the declaring model's own reading
 * (its string reads), so the source stays omitted, as its declaring file
 * left it, rather than planned from the importer with no trace of the
 * failure. Its downstreams keep their edges to it, and are refused as over
 * an upstream that is not planned ({@link refuseOverMissingUpstreams}).
 */
function withoutFailedPersistLegSources(parts: BuildPlanParts): BuildPlanParts {
   const failed = omittedIn(parts.omittedSources, "persist_companion_failed");
   const drop = new Set(
      Object.entries(parts.tables)
         .filter(([id, t]) => t.kind === "persist" && failed(id))
         .map(([id]) => id),
   );
   if (drop.size === 0) return parts;
   const keep = (id: string) => !drop.has(id);
   return {
      ...parts,
      builds: parts.builds
         .map((build) => ({
            ...build,
            order: build.order.filter(keep),
            dependsOn: Object.fromEntries(
               Object.entries(build.dependsOn).filter(([id]) => keep(id)),
            ),
         }))
         .filter((build) => build.order.length > 0),
      tables: Object.fromEntries(
         Object.entries(parts.tables).filter(([id]) => keep(id)),
      ),
   };
}

/**
 * The one tail of every package plan, the load worker's and the main
 * thread's: each connection a build runs on resolved and its digest read,
 * then the parts finished ({@link finishBuildPlan}). A connection whose
 * digest could not be read is reported as a `connection_digest_skipped`
 * finding (`plan_diagnostics.ts`).
 */
export async function finishPackagePlan(
   parts: BuildPlanParts,
   ctx: Omit<
      Parameters<typeof finishBuildPlan>[1],
      | "connectionDigests"
      | "connections"
      | "upstreamSchemas"
      | "targetContainers"
   > & {
      getMalloyConnection(name: string): Promise<MalloyConnection>;
      /**
       * Read the native column types of the tables the plan's sources read
       * (the load's catalog read, or a run's reuse of its load's readings).
       * Absent, none is read and every address is its SQL's alone: a spec's.
       */
      readUpstreamSchemas?: UpstreamSchemaReader;
      /**
       * Read whether the containers the plan's database tables are placed in
       * exist, each once. Absent, none is read and none is refused for it: a
       * spec's.
       */
      readTargetContainers?: TargetContainerPlanReader;
   },
): Promise<FinishedBuildPlan> {
   const {
      getMalloyConnection,
      readUpstreamSchemas,
      readTargetContainers,
      ...finish
   } = ctx;
   const connections = await resolvePackageConnections(
      { getMalloyConnection },
      parts.builds.map((b) => b.connectionName),
   );
   const connectionDigests = await resolveConnectionDigests(
      connections,
      parts.builds,
      (connectionName) =>
         reportPlanDiagnostic(
            "warn",
            "connection_digest_skipped",
            "Skipping connection digest; connection did not resolve",
            { connectionName },
         ),
   );
   const upstreamSchemas = readUpstreamSchemas
      ? await readUpstreamSchemas(planUpstreamTables(parts.tables))
      : undefined;
   const containers = planTargetContainers(parts.tables);
   const targetContainers =
      readTargetContainers && containers.length > 0
         ? await readTargetContainers(containers)
         : undefined;
   return finishBuildPlan(parts, {
      ...finish,
      connectionDigests,
      ...(upstreamSchemas ? { upstreamSchemas } : {}),
      ...(targetContainers ? { targetContainers } : {}),
      connections,
   });
}

/**
 * Reads the native column types of `tables`, each answered by
 * `upstreamTableKey`: a reading for every table asked, never a throw.
 */
export type UpstreamSchemaReader = (
   tables: UpstreamTable[],
) => Promise<UpstreamSchemaReadings>;

/**
 * Reads whether each of `containers` exists, each answered by
 * `targetContainerKey`: a reading for every container asked, never a throw.
 */
export type TargetContainerPlanReader = (
   containers: TargetContainer[],
) => Promise<TargetContainerReadings>;

/**
 * The container a planned database table's `name=` places it in: every
 * segment of it before the table's own (the name a run writes, as
 * `selfAssignTableName` reads it). None for a `storage=` table, whose
 * destination is checked where it is configured, nor for a bare name, which
 * lands in the connection's default schema or dataset.
 */
function targetContainerOf(source: PersistSource): TargetContainer | undefined {
   if (declaredStorage(source) !== undefined) return undefined;
   const name = deriveAnnotationFields(source).name;
   const container = name ? containerOfTableName(name) : undefined;
   return container
      ? { connectionName: source.connectionName, container }
      : undefined;
}

/**
 * Every container the plan's database tables are placed in, distinct, in a
 * stable order: what a plan reads once per connection and container.
 */
function planTargetContainers(
   tables: Readonly<Record<string, { source: PersistSource }>>,
): TargetContainer[] {
   const out = new Map<string, TargetContainer>();
   for (const { source } of Object.values(tables)) {
      const target = targetContainerOf(source);
      if (target) out.set(targetContainerKey(target), target);
   }
   return [...out.entries()]
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
      .map(([, t]) => t);
}

/**
 * Every table the plan's sources read (their `reads`), distinct, in a stable
 * order: what a load reads the catalog for.
 */
function planUpstreamTables(
   tables: Readonly<Record<string, { source: PersistSource }>>,
): UpstreamTable[] {
   const out = new Map<string, UpstreamTable>();
   for (const { source } of Object.values(tables)) {
      for (const read of upstreamTablesOf(source) ?? []) {
         out.set(upstreamTableKey(read), read);
      }
   }
   return [...out.entries()]
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
      .map(([, t]) => t);
}

/**
 * Project a finished build plan ({@link finishBuildPlan}) into its
 * {@link PackagePlan}. Reads the connection digests, never the live
 * connections, so it runs the same in the package-load worker as on the main
 * thread; counts each refusal into `eligibilityRefused` (and into `counts`,
 * which a caller holds when the derivation may throw) and records none.
 */
export function derivePackagePlan(
   compiled: Omit<FinishedBuildPlan, "connections">,
   materializationConfig: WirePackageMaterialization | null,
   counts: EligibilityRefusals = {},
): PackagePlan<PackageAnnotationFinding> {
   const incrementalDeclarations = collectIncrementalDeclarations(
      compiled.tables,
   );
   // Each table's eligibility, decided once, and each refused source counted
   // once.
   const verdicts = planVerdicts(compiled);
   for (const { counted } of verdicts.values()) {
      if (counted) countRefusal(counts, counted);
   }
   // A plan that lost sources is not "no plan": it is kept, so a host reads
   // `omittedSources` rather than an empty plan.
   const derived =
      compiled.builds.length === 0 && !compiled.omittedSources.length
         ? null
         : deriveBuildPlan(compiled, materializationConfig, verdicts);
   const projected = projectRefusals(
      derived,
      compiled.annotationFindings,
      counts,
   );
   const { annotationFindings, refusalNotices } = projected;
   const refusedPlan = withRefusalOrigins(
      projected.plan,
      compiled.tables,
      refusalNotices,
   );
   const asOfBuild = asOfBuildOf(refusedPlan, compiled.tables);
   const plan = withAsOfBuild(refusedPlan, asOfBuild);
   return {
      plan,
      tables: tablePlanDataOf(compiled.tables),
      builds: compiled.builds,
      connectionDigests: compiled.connectionDigests,
      connectionTypes: compiled.connectionTypes ?? {},
      ...(compiled.proxiedConnections
         ? { proxiedConnections: compiled.proxiedConnections }
         : {}),
      managedConnections: compiled.managedConnections ?? [],
      buildConnectionNames: [
         ...new Set(compiled.builds.map((b) => b.connectionName)),
      ].sort(),
      versionScoped: compiled.versionScoped === true,
      tableFolds: { ...compiled.tableFolds },
      upstreamSchemas: { ...compiled.upstreamSchemas },
      addresses: { ...compiled.addresses },
      compilerKeys: compilerKeysOf(compiled),
      annotationFindings,
      modelGateLines: compiled.modelGateLines,
      persistedViews: compiled.persistedViews ?? {},
      refusalNotices,
      refusedRollups: refusedRollupsOf(plan, compiled.tables),
      sourceEligibility: collectSourceEligibility(compiled, verdicts),
      databaseSourceEligibility: collectDatabaseSourceEligibility(
         compiled,
         verdicts,
      ),
      rollupsKeepingGates: Object.entries(compiled.tables)
         .filter(
            ([, table]) =>
               table.rollup !== undefined &&
               rollupGateEnforcedAtRead(table.rollup),
         )
         .map(([sourceID]) => sourceID)
         .sort(),
      incrementalDeclarations,
      materializePlans: materializePlansOf(compiled.tables),
      asOfBuild,
      accessReads: [...(compiled.accessReads ?? [])],
      ...(compiled.stringCapabilityReads &&
      Object.keys(compiled.stringCapabilityReads).length > 0
         ? { stringCapabilityReads: { ...compiled.stringCapabilityReads } }
         : {}),
      ...(compiled.missingContainers &&
      Object.keys(compiled.missingContainers).length > 0
         ? { missingContainers: { ...compiled.missingContainers } }
         : {}),
      eligibilityRefused: { ...counts },
   };
}

/**
 * `plan` with `asOfBuild: true` on each source entry stored as of its build,
 * so a host that reuses a ready table by its address can tell it must
 * rebuild this one on every run.
 */
function withAsOfBuild(
   plan: BuildPlan | null,
   asOfBuild: Readonly<Record<string, AsOfBuildSource>>,
): BuildPlan | null {
   if (!plan || Object.keys(asOfBuild).length === 0) return plan;
   const sources = { ...plan.sources };
   for (const sourceID of Object.keys(asOfBuild)) {
      const entry = sources[sourceID];
      if (entry) sources[sourceID] = { ...entry, asOfBuild: true };
   }
   return { ...plan, sources };
}

/** The planned tables stored as of their build (`PackagePlan.asOfBuild`). */
function asOfBuildOf(
   plan: BuildPlan | null,
   tables: Readonly<Record<string, TablePlan>>,
): Record<string, AsOfBuildSource> {
   const out: Record<string, AsOfBuildSource> = {};
   for (const [sourceID, table] of Object.entries(tables)) {
      if (!plan?.sources?.[sourceID]) continue;
      if (!storedAsOfBuild(table.source, table.kind)) continue;
      out[sourceID] = {
         name: table.source.name,
         ...(table.modelPath ? { modelPath: table.modelPath } : {}),
         reads: currentTimeReadsOf(table.source),
      };
   }
   return out;
}

/** Each planned table as plain data: its compiled source and target left out. */
function tablePlanDataOf(
   tables: Readonly<Record<string, TablePlan>>,
): Record<string, TablePlanData> {
   return Object.fromEntries(
      Object.entries(tables).map(([sourceID, table]) => {
         const {
            source,
            target: _target,
            overStoredBase,
            columnOrigins: _origins,
            ...data
         } = table as TablePlan & { overStoredBase?: unknown };
         return [
            sourceID,
            {
               ...data,
               name: source.name,
               connectionName: source.connectionName,
               ...(overStoredBase ? { overStoredBaseCandidate: true } : {}),
            } as TablePlanData,
         ];
      }),
   );
}

/** {@link PackagePlan.compilerKeys}. */
function compilerKeysOf(
   compiled: Pick<
      CompiledBuildPlan,
      "tables" | "connectionDigests" | "tableFolds"
   > & { addresses: PlanAddresses },
): Record<string, string> {
   const keys: Record<string, string> = {};
   for (const [sourceID, { source, target }] of Object.entries(
      compiled.tables,
   )) {
      try {
         const address = planAddressOf(compiled, sourceID);
         const key = compilerBuildId(source, target);
         if (key !== address) keys[address] = key;
      } catch {
         // Unaddressable: refused on its own path.
      }
   }
   return keys;
}

/**
 * The compiled plan less each source whose VALID incremental declaration this
 * deployment cannot honour (incremental_policy's rules 6, 7 and 12), each
 * reported as its route's `*-not-built` warning: not built, answered live,
 * and the rest of the package loads. An invalid declaration is left in, for
 * the load's incremental gate to fail.
 */
function refuseIncrementalUnbuildable<
   T extends Omit<FinishedBuildPlan, "connections">,
>(compiled: T): T {
   const declarations = collectIncrementalDeclarations(compiled.tables);
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
   // An author collision is invalid whatever else is wrong with the source:
   // a source sharing a table is left in for the collision check to judge.
   const shared = sharedTables(compiled);
   for (const [sourceID, declaration] of Object.entries(declarations)) {
      const source = compiled.tables[sourceID]?.source;
      if (!source || shared.has(sourceID)) continue;
      const view = persistedViewOf(source);
      const reason = incrementalUnbuildableReason({
         sourceName: view?.sourceName ?? source.name,
         ...(view ? { viewName: view.viewName } : {}),
         dialect: source.dialectName,
         declaration,
      });
      if (reason === undefined) continue;
      dropped.add(sourceID);
      findings.push(
         notBuiltFinding(compiled, sourceID, "incremental_unsupported", reason),
      );
   }
   // An extension table of a dropped parent has no parent's table to build
   // over, and is never built over the raw chain: refused with it.
   for (let more = dropped.size > 0; more; ) {
      more = false;
      for (const [sourceID, table] of Object.entries(compiled.tables)) {
         const parent = table.materialize?.buildsOver;
         if (
            !parent ||
            dropped.has(sourceID) ||
            !dropped.has(parent.sourceID)
         ) {
            continue;
         }
         dropped.add(sourceID);
         findings.push(
            notBuiltFinding(
               compiled,
               sourceID,
               UPSTREAM_TABLE_UNUSABLE_REASON,
               extensionRefusal(
                  table.materialize!,
                  parent.sourceName,
                  `which is not built (its incremental refresh is not ` +
                     `supported here)`,
               ).reason,
            ),
         );
         more = true;
      }
   }
   return withoutSources(compiled, findings, dropped);
}

/**
 * The compiled plan less every stored source the package's extract scan
 * found over an extract's reader (`extract-reader-stored`): an extract's
 * refresh would not rebuild its table, so it is refused alone, under reason
 * `extract_reader_stored`, with a load warning line `<file>:<line>:
 * [extract-reader-stored] <message>`. It is not stored: a query on it runs
 * over the extract's copy, never the origin. The package keeps loading.
 */
function refuseExtractReaderStored<
   T extends Omit<FinishedBuildPlan, "connections">,
>(compiled: T, found: readonly ExtractReaderStoredSource[]): T {
   if (found.length === 0) return compiled;
   // By model and name together: two models may declare the same name.
   const byDeclaration = new Map(
      found.map((f) => [`${f.modelPath}\u0000${f.sourceName}`, f]),
   );
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
   for (const [sourceID, table] of Object.entries(compiled.tables)) {
      const { source, modelPath } = table;
      const view = persistedViewOf(source);
      // The stored source's declared name: its own, its #(materialize)'s,
      // its rollup's base's, its persisted view's source's, or its
      // persisted query's.
      // A persisted query's build source is `<query>__query`.
      const query = isPersistedResultSourceID(source.sourceID)
         ? /^(.+)__query$/.exec(source.name)?.[1]
         : undefined;
      const entry = [
         source.name,
         table.materialize?.sourceName,
         table.rollup?.baseSourceName,
         view?.sourceName,
         query,
      ]
         .filter((n): n is string => n !== undefined)
         .map((n) => byDeclaration.get(`${modelPath}\u0000${n}`))
         .find((f) => f !== undefined);
      if (!entry) continue;
      dropped.add(sourceID);
      findings.push({
         route: "@",
         tier: "unservable",
         code: EXTRACT_READER_STORED_CODE,
         reason: "extract_reader_stored",
         message: entry.message,
         subject: entry.sourceName,
         model: entry.modelPath,
         at: {
            url: "",
            range: {
               start: { line: entry.line, character: 0 },
               end: { line: entry.line, character: 0 },
            },
         },
         refused: {
            ...refusalKey(
               sourceID,
               source.name,
               "extract_reader_stored",
               tierOf(declaredStorage(source)),
            ),
            // Its table is dropped here, before origins are read off it.
            origin: originOfTable(table.kind, sourceID),
         },
      });
   }
   return withoutSources(compiled, findings, dropped);
}

/** The code of a stored source refused over an extract's reader. */
export const EXTRACT_READER_STORED_CODE = "extract-reader-stored";

/**
 * An extract's address (`<target>__x<16 hex>`, or `<target>__xrefused` for
 * one refused at load), which its readers compile to: a stored source
 * reading one reads an extract's reader.
 */
const EXTRACT_TABLE = /__x(?:[0-9a-f]{16}|refused)"?$/i;

/**
 * The compiled plan less every source a table of whose `reads` has no
 * reading (`unread: "read_failed"`: its catalog read failed, after the
 * reader's retries, and this process holds no earlier reading of it), each
 * refused alone as `upstream_unread` under its mechanism's `*-not-built`
 * warning naming the table. Its content address would fold an unknown
 * schema, which a later successful read moves, so it is neither built nor
 * served: it answers live, no run builds it, and a host's instruction for it
 * is refused, until a reload or a plan refresh reads the catalog and plans it
 * at its address. A reading of what the catalog holds (`no_catalog`,
 * `not_found`, `ambiguous`) is a stable fold and refuses nothing.
 */
function refuseUpstreamUnread<T extends Omit<FinishedBuildPlan, "connections">>(
   compiled: T,
): T {
   const readings = compiled.upstreamSchemas;
   if (!readings) return compiled;
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
   for (const [sourceID, { source }] of Object.entries(compiled.tables)) {
      const unread = (upstreamTablesOf(source) ?? []).filter((t) => {
         const reading = readings[upstreamTableKey(t)];
         return reading !== undefined && "unread" in reading
            ? reading.unread === "read_failed"
            : false;
      });
      if (unread.length === 0) continue;
      dropped.add(sourceID);
      const tables = unread
         .map((t) => `"${t.table}" on connection "${t.connectionName}"`)
         .join(", ");
      const finding = notBuiltFinding(
         compiled,
         sourceID,
         "upstream_unread",
         `the columns of ${tables}, which its build reads, could not be ` +
            "read from the warehouse's catalog, so its table's address is " +
            "not known; it is planned once a reload, or a plan refresh, " +
            "reads them",
      );
      // A source over an extract's reader is answered from its author's
      // model, which reads the extract's own table and never its origin, so
      // "live" would mislead: say what answers it instead.
      findings.push(
         unread.some((t) => EXTRACT_TABLE.test(t.table))
            ? {
                 ...finding,
                 message: finding.message.replace(
                    /, so (?:it is answered|the source is served|the view is served|its measures are answered) live:/,
                    ", so it is answered from the extract it reads (never from the extract's origin), and fails until that extract is built:",
                 ),
              }
            : finding,
      );
   }
   return withoutSources(compiled, findings, dropped);
}

/**
 * The compiled plan less every database table whose container its warehouse
 * does not hold (`notFound`), or holds in another location than the
 * connection declares (`otherLocation`), each refused alone as
 * `container_not_found` under its mechanism's `*-not-built` warning naming
 * the container and the fix. No build creates a container, so its build
 * would fail on the warehouse's own "not found". A container whose read
 * failed, or was not read, refuses nothing: the build checks again before
 * it writes anything (`DatabaseTier`). Nor does a source that shares its
 * table with another, whose collision is judged first.
 */
function refuseMissingContainers<
   T extends Omit<FinishedBuildPlan, "connections">,
>(compiled: T, readings: TargetContainerReadings | undefined): T {
   if (!readings) return compiled;
   // A source whose table another source's also is keeps its collision,
   // which fails the load (an invalid annotation outranks an unbuildable
   // one): refusing it here would hide its partner's collision.
   const shared = sharedTables(compiled);
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
   const missing: Record<string, TargetContainer> = {};
   for (const [sourceID, { source }] of Object.entries(compiled.tables)) {
      if (shared.has(sourceID)) continue;
      const target = targetContainerOf(source);
      if (!target) continue;
      const reading = readings[targetContainerKey(target)];
      if (!reading || "found" in reading || "unread" in reading) continue;
      dropped.add(sourceID);
      missing[sourceID] = target;
      findings.push(
         notBuiltFinding(
            compiled,
            sourceID,
            "container_not_found",
            missingContainerReason(target, source.dialectName, reading),
         ),
      );
   }
   const kept = withoutSources(compiled, findings, dropped);
   return dropped.size === 0
      ? kept
      : {
           ...kept,
           missingContainers: { ...kept.missingContainers, ...missing },
        };
}

/**
 * The `*-not-built` finding refusing the plan's source `sourceID` alone, as
 * `reason`, under its mechanism's code: a `#(materialize)` source's, a
 * persisted view's, a rollup's, or a `#@ persist` source's.
 */
function notBuiltFinding(
   compiled: Omit<FinishedBuildPlan, "connections">,
   sourceID: string,
   reason: RefusedReason,
   why: string,
): PackageAnnotationFinding {
   const table = compiled.tables[sourceID];
   const source = table.source;
   const model = table.modelPath ?? "";
   const tier = tierOf(declaredStorage(source));
   const refused = refusalKey(sourceID, source.name, reason, tier);
   if (table.materialize) {
      return materializeRefusalFinding(
         {
            sourceName: table.materialize.sourceName,
            sourceID,
            reason: why,
            outcome: { refused: { reason, tier } },
         },
         model,
      );
   }
   const view = persistedViewOf(source);
   if (view) {
      return {
         ...persistedViewRefusalFinding(
            { ...view, sourceID, reason: why, outcome: { refused: reason } },
            model,
         ),
         // Keyed by the source the plan holds.
         refused,
      };
   }
   return {
      route: "@",
      tier: "unservable",
      ...(table.kind === "rollup"
         ? {
              code: ROLLUP_NOT_BUILT_CODE,
              message: `Rollup "${source.name}" is not built, so its measures are answered live: ${why}.`,
           }
         : {
              code: PERSIST_NOT_BUILT_CODE,
              message: `#@ persist source "${source.name}" is not built, so it is answered live: ${why}.`,
           }),
      subject: source.name,
      model,
      refused,
   };
}

/** A persisted view's generated build source, read back to the author's names. */
function persistedViewOf(
   source: PersistSource,
): { sourceName: string; viewName: string } | undefined {
   if (!isPersistedResultSourceID(source.sourceID)) return undefined;
   const match = /^(.+)__(.+)__view$/.exec(source.name);
   return match ? { sourceName: match[1], viewName: match[2] } : undefined;
}

/** The mechanism a refusal's `*-not-built` warning code names. */
const ORIGIN_OF_NOT_BUILT_CODE: Readonly<Record<string, TableOrigin>> = {
   [PERSIST_NOT_BUILT_CODE]: "persist",
   [MATERIALIZE_NOT_BUILT_CODE]: "materialize",
   [PERSIST_VIEW_NOT_BUILT]: "view",
   [PERSIST_QUERY_NOT_BUILT]: "query",
   [ROLLUP_NOT_BUILT_CODE]: "rollup",
};

/**
 * The plan with each refusal record's `origin`, the mechanism that declared
 * it, read off the plan and never off a name: a rollup's record (`tier`
 * `preaggregate`), a persisted view's or query's generated build source, the
 * planned table's kind, and, for a declaration refused before it was
 * planned, the mechanism its `*-not-built` warning names.
 */
function withRefusalOrigins(
   plan: BuildPlan | null,
   tables: Readonly<Record<string, Pick<TablePlan, "kind">>>,
   notices: RefusalNotices,
): BuildPlan | null {
   const refused = plan?.refusedSources;
   if (!plan || !refused || Object.keys(refused).length === 0) return plan;
   const originOf = (sourceID: string, tier: string): TableOrigin => {
      // How a record before this release said rollup.
      if (tier === "preaggregate") return "rollup";
      if (isPersistedResultSourceID(sourceID)) {
         return originOfTable("view", sourceID);
      }
      const table = tables[sourceID];
      if (table) return originOfTable(table.kind, sourceID);
      const declared = notices[sourceID]?.origin;
      if (declared) return declared;
      return (
         ORIGIN_OF_NOT_BUILT_CODE[notices[sourceID]?.code ?? ""] ?? "persist"
      );
   };
   return {
      ...plan,
      refusedSources: Object.fromEntries(
         Object.entries(refused).map(([sourceID, r]) => [
            sourceID,
            { ...r, origin: originOf(sourceID, r.tier) },
         ]),
      ),
   };
}

/** {@link PackagePlan.refusedRollups}. */
function refusedRollupsOf(
   plan: BuildPlan | null,
   tables: Readonly<Record<string, Pick<TablePlan, "rollup">>>,
): Record<string, RefusedRollup> {
   const out: Record<string, RefusedRollup> = {};
   for (const sourceID of Object.keys(plan?.refusedSources ?? {})) {
      const rollup = tables[sourceID]?.rollup;
      if (!rollup) continue;
      out[sourceID] = {
         baseSourceName: rollup.baseSourceName,
         grainDimensions: rollup.grainDimensions,
      };
   }
   return out;
}

/**
 * What an incremental pair table's plan adds to its declaration: the parent
 * key each refresh replaces rows by, and its two generated windows taken off
 * `calculateFields`. Both are partitioned by that key, and the watermark is
 * one value per parent, so a delta holds whole parents and the windows over
 * it compute what the full build's do; the window gate exists for frames that
 * reach outside a delta, which these cannot. Nothing for any other source.
 */
function pairDeclaration(
   declaration: IncrementalDeclaration,
   plan: MaterializePlan | undefined,
): Partial<IncrementalDeclaration> {
   const pair = plan?.pair;
   const blocks = plan?.pairBlocks;
   const watermark = blocks?.watermark ?? pair?.watermark;
   if (!pair || !watermark) return {};
   const delta = pairDelta(pair, blocks);
   const generated = new Set([
      pair.parentRowColumn,
      watermark.column,
      ...(delta.checks ?? []).map((c) => c.flag),
   ]);
   return {
      pair: delta,
      calculateFields: declaration.calculateFields.filter(
         (name) => !generated.has(name),
      ),
   };
}

/**
 * The flags a pair table's delta checks, as the build writes them
 * (`pairFlags`): one table of one hop checks its parent-row flag alone (the
 * default); a path checks each level's flag over the keys down to it; a table
 * of several blocks checks every flag within each block, over that block's
 * own keys (a flag past a block's own leaf partitions on every key it has).
 */
function pairDelta(
   pair: NonNullable<MaterializePlan["pair"]>,
   blocks: MaterializePlan["pairBlocks"],
): PairDelta {
   const base = { parentKey: pair.parentKey, parentRow: pair.parentRowColumn };
   const flagsOf = (p: typeof pair, levels: number, lane?: number) => {
      const keys = pairKeyColumns(p);
      return Array.from({ length: levels }, (_, level) => ({
         flag: level === 0 ? p.parentRowColumn : pairLevelRowColumn(level),
         keys: keys.slice(0, Math.min(level, keys.length - 1) + 1),
         ...(lane !== undefined ? { lane } : {}),
      }));
   };
   if (blocks) {
      return {
         ...base,
         checks: blocks.blocks.flatMap((p, lane) =>
            flagsOf(p, blocks.levels, lane),
         ),
         laneColumn: blocks.laneColumn,
         lanes: blocks.blocks.length,
      };
   }
   if (!pair.hops || pair.hops.length === 0) return base;
   return { ...base, checks: flagsOf(pair, 1 + pair.hops.length) };
}

/**
 * Each source's resolved incremental declaration, keyed by sourceID (two models
 * may declare same-named sources). Computed here because the gates need the
 * compiled output schema and query definition, which the wire plan does not
 * carry. Also used by the build path (MaterializationService.incrementalRunContext).
 */
export function collectIncrementalDeclarations(
   /**
    * The planned tables by sourceID; a `#(materialize)` plan's rolling window
    * rides on its declaration, for the refresh's delete.
    */
   tables: Readonly<Record<string, Pick<TablePlan, "source" | "materialize">>>,
): Record<string, IncrementalDeclaration> {
   const declarations: Record<string, IncrementalDeclaration> = {};
   for (const [sourceID, { source, materialize: plan }] of Object.entries(
      tables,
   )) {
      try {
         const declaration = resolveIncrementalDeclaration(
            source,
            deriveAnnotationFields(source),
         );
         // Only a lower bound deletes; an upper bound is left out of the
         // build, so every refresh appends and keeps every row.
         const window = deletingWindowsOf(plan?.readTimeTerms);
         declarations[sourceID] = {
            ...declaration,
            ...(window.length ? { rollingWindow: window } : {}),
            ...pairDeclaration(declaration, plan),
         };
      } catch (err) {
         // One unreadable source must not cost the package its plan. "No
         // declaration" is safe: the build path dispatches a delta only for a
         // declaration it can read.
         reportPlanDiagnostic(
            "warn",
            "incremental_declaration_unread",
            "Failed to resolve a source's incremental declaration",
            {
               sourceID,
               code: errorCodeOf(err),
            },
         );
      }
   }
   return declarations;
}

/**
 * The refusal of a `storage=` view or query over upstreams in its own
 * destination whose build there was not proven (storage_over_stored.ts), as
 * `upstream_table_unusable`, or undefined when it was: it is built from the
 * proven text, or not at all, never by recomputing its upstreams from raw.
 */
function storageOverStoredRefusal(
   inDestination: StorageOverStored,
   source: PersistSource,
   planned: PersistedViewPlan | PersistedQueryPlan,
   modelPath: string,
): PackageAnnotationFinding | undefined {
   const why =
      "refused" in inDestination
         ? inDestination.refused
         : sameColumnsOverStandIn(inDestination.source, source)
           ? undefined
           : "its build over them did not compile to the planned table (a Publisher bug worth reporting)";
   if (why === undefined) return undefined;
   const reason =
      `its upstreams are stored in its storage= destination ` +
      `'${planned.storage}', where it is built over their tables, and ` +
      `${why}; a view or query is never built by recomputing its ` +
      `upstreams from raw`;
   return planned.kind === "query"
      ? persistedQueryRefusalFinding(
           {
              queryName: planned.queryName,
              reason,
              refusal: UPSTREAM_TABLE_UNUSABLE_REASON,
              declaringURL: planned.declaringURL,
              ...(planned.storage !== undefined
                 ? { storage: planned.storage }
                 : {}),
           },
           modelPath,
        )
      : persistedViewRefusalFinding(
           {
              ...planned,
              reason,
              outcome: { refused: UPSTREAM_TABLE_UNUSABLE_REASON },
           },
           modelPath,
        );
}
