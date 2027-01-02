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
 * It imports nothing from `service/package/model.ts`, so the load worker can run it.
 */

import { STORED_ADDRESS_SCHEME } from "../../address/stored_address";
import { buildTargetsOf } from "../../governance/build_statement";
import { parseSourceID } from "../../core/source_identity";
import type { ExtractReaderStoredSource } from "../domain/plan_input";
import { namesExtractAddress } from "../domain/extract_generation";
import { refusalKey } from "./refusal";
import type { RefusedReason } from "../domain/types";
import { errorCodeOf } from "../../../error_code";
import { stepsOutside } from "../../../path_safety";
import type { KeyCheckCompiler } from "../domain/key_check";
import {
   modelDefIfAny,
   modelDefOf,
   modelDefOfModel,
   plannedModelDefOf,
   sourceDefOf,
} from "../../model/ir/compiled_model";
import type {
   Connection as MalloyConnection,
   DocumentLocation,
   Model as MalloyModel,
   ModelDef,
   ModelMaterializer,
   PersistSource,
   Runtime,
   SourceDef,
} from "@malloydata/malloy";
import { Manifest } from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import {
   queryNameOfBuildName,
   readsTable,
   resultOfBuildName,
} from "../domain/table_name";
import { heldRefused, neverLiveOf, UNDER_REFUSE } from "../domain/never_live";
import { settledRefusals } from "./settled_refusals";
import {
   incrementalPolicyRejections,
   incrementalUnbuildableReason,
} from "./incremental_policy";
import { nearMissGateLines } from "./load_gate_text";
import { modelAnnotationFindings } from "../../model/model_annotation_findings";
import { QUERY_METADATA_INVALID_CODE } from "../domain/query_metadata_group";
import {
   MATERIALIZE_INVALID_CODE,
   PERSIST_INVALID_CODE,
   type PackageAnnotationFinding,
   persistRetired,
   routeDeletesKey,
   routeGroup,
} from "../../core/annotations/annotation_reader";
import { readNotesIfAny, tableOwnerOf } from "./declaration";
import type { AnnotationFields } from "../domain/types";
import {
   ownLevelNotes,
   ownModelNoteObjects,
} from "../../core/annotations/annotations";
import { persistNameProblems } from "./persist_annotation_validation";
import { isSourceDef } from "@malloydata/malloy";
import { components } from "../../../api";
import { redactSecrets } from "../../../redaction";
import { reportPlanDiagnostic } from "./plan_diagnostics";
import {
   createGateClassificationDeps,
   collectEntryPointGates,
   resolveGateShape,
   type GateClassificationDeps,
   type GraftScope,
} from "../../governance/gate_classification";
import { malloyGivensToApi, type MalloyGiven } from "../../governance/given";
import { resolveIncrementalDeclaration } from "./incremental_declaration";
import type { IncrementalDeclaration } from "../domain/incremental";
import { isAuthorizeAttributedToEntryPoint } from "./materialization_eligibility";

import {
   companionOmissions,
   GeneratedFiles,
   type CompanionFailure,
   type SynthesizedRuntimeFactory,
} from "../text/generated_files";
import type { RollupPlan } from "../domain/rollup_measures";
import {
   isPersistedQuerySourceID,
   isPersistedResultSourceID,
   materializeKindOf,
   isRollupOrigin,
   originOfTable,
   type TableOrigin,
   type MaterializePlan,
   type OverStoredBase,
   type PersistedQueryPlan,
   type PersistedViewPlan,
   type PersistSourceGateClassification,
   type PersistSourceGateOutcome,
   type TableDefinition,
   type TablePlan,
   viewSubject,
} from "../domain/table_plans";
import {
   materializeRefusal,
   inlineColumnLiveFinding,
   pairFullRefreshFinding,
   extensionRefusal,
   extensionFullRefreshFinding,
   extensionKeepsMovedRowsFinding,
   planModelMaterialize,
   incoherentIncrementalReason,
} from "./materialize_plan";
import { runContainedLeg, type LegOutcome } from "./leg_containment";
import {
   persistedViewCompanionHref,
   ROLLUP_COMPANION_SUFFIX,
   rollupCompanionURLOf,
} from "../text/read_text";
import {
   crossFileReach,
   DOT_DIRECTORY_UNPLANNED,
   otherFileBases,
   reportCompanionFailure,
   tryCompileMaterializeCompanion,
   underDotDirectory,
   type CrossFileCompanions,
} from "./materialize_compile";
import {
   persistDirectiveViews,
   queryRefusal,
   READS_A_GIVEN,
   viewRefusal,
} from "./persisted_view";
import { refusedDeclarationsOf } from "./refused_freshness";
import { storedDeclarations, unplannedOf } from "./refusing_declarations";
import { basesReaching, declaredBases } from "./source_bases";
import {
   declaredPersistQueries,
   persistQueryInvalidFindings,
   persistQueryKeyFindings,
   type DeclaredPersistQuery,
} from "./persisted_query";
import {
   originOfNotBuiltCode,
   refusalCodesOf,
   refusalFinding,
   type PlanRefusal,
   type QueryRefusal,
   type ViewRefusal,
} from "./refusal";
import { tryCompilePersistedViewCompanion } from "./persisted_view_compile";
import { overStoredProven } from "./over_stored_proof";
import { storedSumByJoin } from "../reads/join_grain";
import { redeclaredInBuild } from "../reads/redeclared_builds";
import {
   reachedSourceIDsOf,
   reachedUpstreams,
   UPSTREAM_TABLE_UNUSABLE_REASON,
} from "./downstream_upstreams";
import { pairLeafCheckFailure } from "../domain/column_contract";
import { SourceMap } from "../text/source_map";
import { baseChainOf, freshnessFactsOf } from "./freshness_facts";
import { FRESHNESS_KEY_UNKNOWN_CODE } from "./freshness_checks";
import { overlayKey } from "../../core/overlay_key";
import { deletingWindowsOf } from "./rolling_window";
import {
   storedMaterializeUpstreams,
   type OtherFileBases,
} from "./stored_base_copy";
import {
   tryCompileRollupCompanion,
   type MaterializedBases,
} from "./rollup_compile";
import {
   materializeOwnerAlongChain,
   persistLineFindings,
} from "./persist_plan";
import {
   rollupGateEnforcedAtRead,
   rollupReadsGivenRefusal,
} from "./rollup_plan";
import {
   resolveConnectionTypes,
   resolveRemoteConnectionTypes,
   resolveManagedConnections,
} from "../../connections/connection_type";
import { sourceReads } from "../../model/ir/source_reads";
import {
   declaredNotes,
   type NotedSourceDef,
} from "../../model/ir/declared_notes";
import { collectAccessReads } from "./access_closure";
import {
   admitGivenPositions,
   currentTimeReadsOf,
   storedAsOfBuild,
   type DynamicTerm,
} from "./persist_dynamic_terms";
import { deriveAnnotationFields, deriveColumns } from "./persist_source_fields";
import {
   addressSQL,
   buildSQLOf,
   compilerBuildId,
   foldDistinctTableNames,
   isUnkeyable,
   planAddresses,
   planAddressOf,
   plannedSources,
   plannedTargetOf,
   presentAs,
   renameBuildSourceIDs,
   resolveConnectionDigests,
   withoutSourceIDs,
   sourceBuildsOf,
   upstreamSchemasOfSource,
   askedTablesOf,
   upstreamTablesOf,
   UNTEXTABLE,
   type PlanAddresses,
} from "./addressing";
import { withReadEdges } from "./table_reads";
import {
   columnOriginsOf,
   type UpstreamSchemaReadings,
   type UpstreamTable,
   isUnreadTable,
   upstreamTableKey,
} from "../domain/upstream_schemas";
import {
   containerOfTableName,
   missingContainerReason,
   readContainersOf,
   readLocationsOf,
   spanningLocationsReason,
   type TargetContainer,
   targetContainerKey,
   type TargetContainerReadings,
} from "../domain/target_containers";
import {
   edgesBySourceID,
   materializePlansOf,
   type CompiledBuildPlan as PlannedBuild,
   type RefusedDeclaration,
   type ServedThroughFreshness,
   type SourceBuild,
} from "../domain/compiled_build_plan";
import {
   freshnessValueProblem,
   freshnessWindowSeconds,
} from "../domain/freshness";
import {
   databaseRefusalsByAddress,
   collectDatabaseSourceEligibility,
   EligibilityCheckFailed,
   planVerdicts,
   collidingMaterialize,
   NO_REFUSALS,
   rewrittenNames,
   type Refusals,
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
   type PersistedQueryName,
   type PersistedViewName,
   type RefusalNotices,
   type HeldRollup,
   type RefusedRollup,
   type SourceBase,
   type TablePlanData,
} from "../domain/package_plan";
import {
   declaredFreshnessMaxSeconds,
   resolveFreshness,
   resolveQueryMetadata,
   tagFreshnessLayer,
   type ReadableTag,
} from "./plan_layers";
import {
   finalizeOmissions,
   omittedFromFile,
   type Omission,
   type OmittedSourceReason,
   UPSTREAM_CHECK_INCOMPLETE,
} from "../domain/omitted_sources";

import type { WirePackageMaterialization } from "./plan_layers";
import type {
   BoundTableContract,
   BuildPlanPackage,
   PackageFileData,
   StoredAddressPort,
} from "../domain/plan_input";
import {
   type AddressReads,
   collectAddressReads,
   packageFileCandidates,
   type StoredAddressInputs,
   textAddressesOf,
} from "./text_addresses";
import { COMPILE_ROOT, diskFile } from "../../core/compile_root";

// What importers outside plan/ read through this module, the one plan/
// module the import-direction rule admits them to (run_plan.ts, model.ts
// and the load worker).
export {
   collectPlanDiagnostics,
   observeUnscopedPlanDiagnostics,
   reportPlanFailedOnModel,
} from "./plan_diagnostics";
export { deriveAnnotationFields, deriveColumns } from "./persist_source_fields";
export {
   composeDeclaredQueryMetadata,
   layerDeclaredQueryMetadata,
   resolveQueryMetadata,
   type ReadableTag,
   type WirePackageMaterialization,
} from "./plan_layers";
export { sharedTables, tierGateInputs } from "./eligibility_collect";
export {
   newCrossFileCompanions,
   type CrossFileCompanions,
} from "./materialize_compile";

type WireBuildGraph = components["schemas"]["BuildGraph"];
type WirePersistSourcePlan = components["schemas"]["PersistSourcePlan"];
type WireTableRead = components["schemas"]["TableRead"];
type WireRefusedSource = components["schemas"]["RefusedSource"];
type WireStrippedTerm = components["schemas"]["StrippedTerm"];
type BuildPlan = components["schemas"]["BuildPlan"];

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
   > & {
      /**
       * Each table a refusal pass of {@link finishBuildPlan} dropped, by
       * sourceID, as it was planned: its refusal's `freshness` (and so its
       * `neverLive`) is read from it ({@link withRefusedFreshness}).
       */
      refusedTables?: Readonly<Record<string, TablePlan>>;
   };

function wireTerm(term: DynamicTerm): WireStrippedTerm {
   return { code: term.code, givens: term.givens };
}

/**
 * The plan's `strippedTerms` for one source. Omits a field
 * rather than reporting a wrong one (the gate normally refuses such a source
 * first). Informational only: the build re-resolves these.
 */
function planDynamicFields(source: PersistSource): {
   strippedTerms?: WireStrippedTerm[];
} {
   const out: { strippedTerms?: WireStrippedTerm[] } = {};
   const classified = admitGivenPositions(source);
   if (classified.ok && classified.terms.length > 0) {
      out.strippedTerms = classified.terms.map(wireTerm);
   }
   return out;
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
   entryPoint: GateEntryPoint,
   modelDef: ModelDef,
   materializer: ModelMaterializer,
   deps: GateClassificationDeps,
   cacheScope: string,
): Promise<PersistSourceGateOutcome> {
   try {
      const def = entryPoint.def;
      const groups = collectEntryPointGates(
         def,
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
         attributed: isAuthorizeAttributedToEntryPoint(def),
         ...(inheritedRowFilter ? { inheritedRowFilter } : {}),
      };
   } catch (err) {
      reportPlanDiagnostic(
         "warn",
         "persist_gate_unclassified",
         "Failed to classify persist source gate; refusing",
         {
            sourceID: entryPoint.sourceID,
            code: errorCodeOf(err),
         },
      );
      return { classification: "rejected", attributed: false };
   }
}

/**
 * The source whose gate {@link classifyPersistSourceGate} classifies: its
 * compiled definition and the sourceID it is reported under. An author
 * source found in its model by sourceID, a persisted query's run target, or
 * a planned persist source ({@link gateEntryPointOf}).
 */
interface GateEntryPoint {
   sourceID: string;
   def: SourceDef;
}

/**
 * A planned persist source as a {@link GateEntryPoint}. Its definition is
 * read when the classification reads it, inside its fail-closed guard.
 */
export function gateEntryPointOf(source: PersistSource): GateEntryPoint {
   return {
      sourceID: source.sourceID,
      get def(): SourceDef {
         // MALLOY-GAP(unfiled): PersistSource.explore (a public Explore, so
         // the gate walk starts from Explore.structDef, not the private slot)
         return sourceDefOf(source) as SourceDef;
      },
   };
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
   /** See {@link CompiledBuildPlan.persistedQueries}. */
   persistedQueries: Record<string, PersistedQueryName>;
   /** See {@link CompiledBuildPlan.omittedSources}. */
   omittedSources: Omission[];
   /** See {@link CompiledBuildPlan.accessReads}: every model's, merged. */
   accessReads: string[];
   /** See {@link CompiledBuildPlan.servedThroughFreshness}: every model's. */
   servedThroughFreshness: Record<string, ServedThroughFreshness>;
   /** See {@link CompiledBuildPlan.refusedDeclarations}: every model's. */
   refusedDeclarations: Record<string, RefusedDeclaration>;
   /** See {@link CompiledBuildPlan.sourceBases}: every model's, whatever they reach. */
   sourceBases: Record<string, readonly SourceBase[]>;
   /** See {@link CompiledBuildPlan.storedDeclarations}. */
   storedDeclarations: Record<
      string,
      NonNullable<CompiledBuildPlan["storedDeclarations"]>[string]
   >;
   /** See {@link CompiledBuildPlan.addressReads}: every model's. */
   addressReads: Record<string, AddressReads>;
}

export function emptyBuildPlanParts(): BuildPlanParts {
   return {
      builds: [],
      tables: {},
      annotationFindings: [],
      modelGateLines: noModelGateLines(),
      persistedViews: {},
      persistedQueries: {},
      omittedSources: [],
      accessReads: [],
      servedThroughFreshness: {},
      refusedDeclarations: {},
      sourceBases: {},
      storedDeclarations: {},
      addressReads: {},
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
   Object.assign(into.persistedQueries, from.persistedQueries);
   into.accessReads = [
      ...new Set([...into.accessReads, ...from.accessReads]),
   ].sort();
   Object.assign(into.servedThroughFreshness, from.servedThroughFreshness);
   Object.assign(into.refusedDeclarations, from.refusedDeclarations);
   Object.assign(into.sourceBases, from.sourceBases);
   Object.assign(into.storedDeclarations, from.storedDeclarations);
   for (const [sourceID, reads] of Object.entries(from.addressReads)) {
      into.addressReads[sourceID] ??= reads;
   }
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

/**
 * What every planned table records of its source: the source, its target,
 * its model, and what its own definition says (its column origins and its
 * base chain), read here once.
 */
export function plannedFacts(
   source: PersistSource,
   modelPath: string,
): Pick<
   TablePlan,
   "source" | "target" | "modelPath" | "columnOrigins" | "baseChain"
> {
   const target = plannedTargetOf(source);
   const { columnOrigins, baseChain } = definitionFacts(
      sourceDefOf(source),
      plannedModelDefOf(source),
   );
   return {
      source,
      ...(target ? { target } : {}),
      modelPath,
      ...(columnOrigins.size > 0 ? { columnOrigins } : {}),
      ...(baseChain ? { baseChain } : {}),
   };
}

/** {@link TablePlan.definition} of a source that is planned as it is written. */
const writtenAs = (source: PersistSource): TableDefinition => ({
   def: sourceDefOf(source),
   modelDef: plannedModelDefOf(source) as ModelDef,
});

/** A planned source's column origins and base chain, from its definition. */
function definitionFacts(
   def: unknown,
   modelDef: unknown,
): Pick<TablePlan, "columnOrigins" | "baseChain"> & {
   columnOrigins: NonNullable<TablePlan["columnOrigins"]>;
} {
   let baseChain: TablePlan["baseChain"];
   try {
      baseChain = baseChainOf(def, modelDef);
   } catch {
      // Unreadable: no chain.
   }
   return { columnOrigins: columnOriginsOf(def), baseChain };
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
 * A companion leg as the plan reads its builds back: its plans by their
 * generated build source's name, unique within the companion (a persisted
 * query's by its build source's sourceID), and, where one table would hold
 * one given value's rows, the refusal of a build that reads a given
 * (`#(materialize)` judges those while planning).
 */
interface CompanionLeg<P> {
   planByName: ReadonlyMap<string, P>;
   planByID?: ReadonlyMap<string, P>;
   readsGiven?(plan: P, source: PersistSource): PlanRefusal;
}

/**
 * A compiled companion's build targets less each that reads a given (refused
 * under `modelPath`), and the leg's planned sources with their plans.
 */
async function companionBuilds<P>(
   parts: BuildPlanParts,
   generated: { runtime: Runtime; model: MalloyModel },
   leg: CompanionLeg<P>,
   modelPath: string,
) {
   const { planByName, planByID, readsGiven } = leg;
   const planOf = (source: PersistSource): P | undefined => {
      if (planByID?.has(source.sourceID)) return planByID.get(source.sourceID);
      const plan = planByName.get(source.name);
      return plan;
   };
   let targets = await buildTargetsOf(generated.runtime, generated.model);
   if (readsGiven) {
      // A table would hold one given value's rows, served to every caller.
      for (const target of targets.connections.flatMap((c) => c.targets)) {
         if (!target.readsGivens) continue;
         for (const source of target.sources) {
            const plan = planOf(source);
            if (plan === undefined) continue;
            addAnnotationFinding(
               parts,
               refusalFinding(readsGiven(plan, source), modelPath),
            );
         }
      }
      targets = {
         ...targets,
         connections: targets.connections.map((c) => ({
            ...c,
            targets: c.targets.filter((t) => !t.readsGivens),
         })),
      };
   }
   const kept = plannedSources(targets).flatMap((source) => {
      const plan = planOf(source);
      return plan === undefined ? [] : [{ source, plan }];
   });
   return { targets, kept };
}

/** The gate classification's deps over `model`'s givens, for `modelPath`. */
function gateDepsFor(
   model: MalloyModel,
   modelPath: string,
): GateClassificationDeps {
   const givens = Array.from(model.givens.values()) as unknown as MalloyGiven[];
   return createGateClassificationDeps(malloyGivensToApi(givens), modelPath);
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
      /** The runtime the author's model compiled in: it plans its `#@ persist` sources. */
      runtime?: Runtime;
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
   // A `query_metadata` value that is not a string fails the load as the
   // near-miss scan's finding, at its line with its rewrite
   // (old_key_forms.ts): the plan's own refusal of it would say the same
   // thing again, with neither.
   const typedMetadata = sourceIDsNoting(
      authorDef,
      typedQueryMetadataFindings(authorDef),
   );
   addCompanionOutcome(
      parts,
      refused
         .filter(
            (r) =>
               !(
                  "malformed" in r.outcome &&
                  r.outcome.malformed === QUERY_METADATA_INVALID_CODE &&
                  typedMetadata.has(r.sourceID)
               ),
         )
         .map((r) => refusalFinding(r, args.modelPath)),
      omitted,
      { failure, modelPath: args.modelPath },
   );
   if (!generated) return undefined;
   for (const [key, compile] of generated.checkCompilers) {
      args.keyCheckCompilers?.set(key, compile);
   }
   // The compiled sources an extension's full-refresh warning compares its
   // watermark on, an imported parent's through the registry.
   const authorMap = SourceMap.of(authorDef);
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
      const reseeds = extensionFullRefreshFinding(plan, args.modelPath, {
         own: authorMap.node(plan.sourceID)?.def,
         parent: plan.buildsOver
            ? authorMap.node(plan.buildsOver.sourceID)?.def
            : undefined,
      });
      if (reseeds) addAnnotationFinding(parts, reseeds);
      const keeps = extensionKeepsMovedRowsFinding(plan, args.modelPath);
      if (keeps) addAnnotationFinding(parts, keeps);
   }
   const planByName = new Map(
      generated.plans.map((p) => [p.buildSourceName, p]),
   );
   const { targets, kept } = await companionBuilds(
      parts,
      generated,
      { planByName },
      args.modelPath,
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
   for (const { source, plan } of kept) {
      if (rename.has(source.sourceID)) continue;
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
         generated.generatedURLs.has(parseSourceID(id)?.url ?? ""));
   parts.builds.push(
      ...sourceBuildsOf(targets).map((b) =>
         withoutCarriedEdges(
            renameBuildSourceIDs(
               withoutSourceIDs(b, unplannedGenerated),
               rename,
            ),
            generated.plans,
         ),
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
         // As its author wrote it: the generated source is on its upstream's table.
         definition: {
            def: authorMap.node(sourceID)?.def,
            modelDef: authorDef,
         },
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
export function pairParentUnusable(
   plan: MaterializePlan,
   boundContract: BoundTableContract | undefined,
): string | undefined {
   const over = plan.buildsOver;
   const leafKeys = over?.mode.pair?.leafKeys;
   if (!over || !leafKeys?.length || !boundContract) return undefined;
   const contract = boundContract(over.sourceID);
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
           { def: authorSource, sourceID },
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
   },
): Promise<void> {
   const { generated, refused, omitted, failure } =
      await tryCompileRollupCompanion(args);
   addCompanionOutcome(
      parts,
      refused.map((r) => refusalFinding(r, args.modelPath)),
      omitted,
      { failure, modelPath: args.modelPath },
   );
   if (!generated) return;
   const planByName = new Map(
      generated.plans.map((p) => [p.rollupSourceName, p]),
   );
   const { targets, kept } = await companionBuilds(
      parts,
      generated,
      {
         planByName,
         readsGiven: (plan, source) => {
            parts.refusedDeclarations[source.sourceID] = {
               freshness: plan.freshness ?? {},
               baseSourceID: plan.baseSourceID,
            };
            return rollupReadsGivenRefusal(plan, source);
         },
      },
      args.modelPath,
   );
   parts.builds.push(...sourceBuildsOf(targets));
   if (kept.length === 0) return;
   const deps = gateDepsFor(generated.model, `${args.modelPath}#preaggregate`);
   for (const { source, plan } of kept) {
      // Proven at plan, and recorded.
      const overStored = provenRollupOverStored(
         source,
         plan,
         generated.overStoredBases.get(source.sourceID),
         parts.tables,
      );
      const unusableUpstream = overStored.overStoredBase
         ? undefined
         : rollupOverDefinition(args, plan);
      parts.tables[source.sourceID] = {
         kind: "rollup",
         ...(unusableUpstream ? { unusableUpstream } : {}),
         ...plannedFacts(source, args.modelPath),
         definition: writtenAs(source),
         rollup: plan,
         ...overStored,
         gate: await classifyPersistSourceGate(
            gateEntryPointOf(source),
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
   // A base another model file declares is planned there: its planned
   // table's source rides on the variant.
   if (base !== undefined && base.kind !== "materialize") return {};
   return overStoredProven(
      source,
      variant,
      base?.source,
      plannedMaterializeOf(tables),
   )
      ? { overStoredBase: variant }
      : {};
}

/** The planned `#(materialize)` table source of `sourceID`, when `tables` hold one. */
function plannedMaterializeOf(
   tables: Readonly<Record<string, TablePlan>>,
): (sourceID: string) => PersistSource | undefined {
   return (sourceID) => {
      const table = tables[sourceID];
      return table?.kind === "materialize" || table?.kind === "pair"
         ? table.source
         : undefined;
   };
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
      .map((id) => `'${parseSourceID(id)?.name ?? id}'`)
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
 * base's definition, recomputing the upstream from raw. That includes an
 * upstream this model's compile cannot see, reached only through another
 * file's import, as a persisted view is refused. Undefined for a rollup
 * over a base no persisted source is under, which builds from its rows as
 * planned.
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
   const materialize = storedMaterializeUpstreams(
      map,
      base,
      args.modelDef,
      path.join(args.packagePath, args.modelPath),
      args.materialized,
   );
   if (materialize && "unusable" in materialize) {
      return `its base reads a persisted upstream, and ${materialize.unusable}`;
   }
   if (materialize && "readsOriginals" in materialize) {
      return (
         "its base reads a persisted upstream in a time zone, or with an " +
         "argument other than its default, so it reads the original data and " +
         "not that upstream's table"
      );
   }
   const upstreams = reachedUpstreams(base, args.modelDef, map);
   if (upstreams.length === 0) return undefined;
   return (
      `its base reads a persisted upstream, and no build over its upstream ` +
      `${upstreams.map((u) => `'${u.name}'`).join(", ")}'s table ` +
      `compiled to the planned table`
   );
}

/**
 * Each persisted view's author names and each persisted query's name, with
 * the spelling each was declared with, by its record's sourceID (refused
 * ones included), so a warning carries the code of the spelling its author
 * wrote.
 */
function recordPersistedResultNames(
   parts: BuildPlanParts,
   refused: readonly ViewRefusal[],
   refusedQueries: readonly QueryRefusal[],
   generated:
      | {
           plans: readonly PersistedViewPlan[];
           queries: readonly PersistedQueryPlan[];
        }
      | undefined,
): void {
   // Each view's author names by its record's sourceID, refused ones
   // included, so no reader splits a build source's name back into them.
   // Two views whose build sources share a name (`a__b -> c` and
   // `a -> b__c`) share one record: it names neither, and every reader
   // treats it as unresolved.
   const names = new Map<string, PersistedViewName | "ambiguous">();
   const name = (sourceID: string, view: PersistedViewName) => {
      const known = names.get(sourceID);
      names.set(
         sourceID,
         known === undefined ||
            (known !== "ambiguous" &&
               known.sourceName === view.sourceName &&
               known.viewName === view.viewName)
            ? view
            : "ambiguous",
      );
   };
   for (const r of refused) {
      if (!("refused" in r.outcome)) continue;
      name(r.outcome.refused.sourceID, {
         sourceName: r.sourceName,
         viewName: r.viewName,
         ...(r.spelling ? { spelling: r.spelling } : {}),
      });
   }
   for (const plan of generated?.plans ?? []) {
      name(plan.buildSourceID, {
         sourceName: plan.sourceName,
         viewName: plan.viewName,
         ...(plan.spelling ? { spelling: plan.spelling } : {}),
      });
   }
   for (const [sourceID, view] of names) {
      if (view === "ambiguous") delete parts.persistedViews[sourceID];
      else parts.persistedViews[sourceID] = view;
   }
   // Each query's name and spelling by its record's sourceID, refused ones
   // included, so its warning carries the code of the spelling it was
   // declared with.
   for (const r of refusedQueries) {
      parts.persistedQueries[r.outcome.refused.sourceID] = {
         queryName: r.queryName,
         ...(r.spelling ? { spelling: r.spelling } : {}),
      };
   }
   for (const query of generated?.queries ?? []) {
      parts.persistedQueries[query.buildSourceID] = {
         queryName: query.queryName,
         ...(query.spelling ? { spelling: query.spelling } : {}),
      };
   }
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
   },
): Promise<void> {
   const authorDef: ModelDef = modelDefOf(args.malloyModel);
   const { generated, refused, refusedQueries, omitted, failure } =
      await tryCompilePersistedViewCompanion({
         ...(args.materialized ? { materialized: args.materialized } : {}),
         packagePath: args.packagePath,
         modelPath: args.modelPath,
         modelDef: authorDef,
         materializer: args.materializer,
         getRuntime: args.getRuntime,
      });
   // A typed `query_metadata` value on a view's note is the near-miss
   // scan's line (typedQueryMetadataFindings), never a second one here.
   const typedAt = locationsOf(typedQueryMetadataFindings(authorDef));
   const viewNotes = (r: ViewRefusal) => {
      const def = Object.values(authorDef.contents ?? {}).find(
         (d) => (d as { sourceID?: unknown }).sourceID === r.sourceID,
      ) as { fields?: { name?: unknown; as?: unknown }[] } | undefined;
      const view = def?.fields?.find((f) => (f.as ?? f.name) === r.viewName);
      return view ? notesOf(view) : [];
   };
   addCompanionOutcome(
      parts,
      [
         ...refused
            .filter(
               (r) =>
                  !(
                     "malformed" in r.outcome &&
                     typedQueryMetadataRefusal({ code: r.outcome.malformed }) &&
                     notesHold(viewNotes(r), typedAt)
                  ),
            )
            .map((r) => refusalFinding(r, args.modelPath)),
         ...refusedQueries.map((r) => refusalFinding(r, args.modelPath)),
      ],
      omitted,
      { failure, modelPath: args.modelPath },
   );
   recordPersistedResultNames(parts, refused, refusedQueries, generated);
   if (!generated) return;
   type Planned = { plan?: PersistedViewPlan; query?: PersistedQueryPlan };
   const { targets, kept: planned } = await companionBuilds<Planned>(
      parts,
      generated,
      {
         planByName: new Map(
            generated.plans.map((plan) => [plan.buildSourceName, { plan }]),
         ),
         planByID: new Map(
            generated.queries.map((query) => [query.buildSourceID, { query }]),
         ),
         readsGiven: ({ query, plan }) =>
            plan
               ? viewRefusal(plan, READS_A_GIVEN, { refused: "reads_given" })
               : queryRefusal(query!, READS_A_GIVEN, "reads_given"),
      },
      args.modelPath,
   );
   const ctx = {
      authorDef,
      materializer: args.materializer,
      deps: gateDepsFor(args.malloyModel, args.modelPath),
      modelPath: args.modelPath,
   };
   let kept = 0;
   for (const {
      source,
      plan: { query, plan },
   } of planned) {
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
               plannedMaterializeOf(parts.tables),
            )
         ) {
            const reason =
               "its build over its upstreams' stored tables did not compile " +
               "to the planned table (a Publisher bug worth reporting), and " +
               "a view or query is never built by recomputing its upstreams " +
               "from raw";
            addAnnotationFinding(
               parts,
               refusalFinding(
                  query
                     ? queryRefusal(query, reason, "generated_build_failed")
                     : viewRefusal(plan!, reason, {
                          refused: "generated_build_failed",
                       }),
                  args.modelPath,
               ),
            );
            continue;
         }
      }
      kept++;
      // A persisted query's table is a view's, built from the same
      // companion and read by an exact call.
      const unusableUpstream = viewUnusableUpstream(
         generated,
         source.sourceID,
         overStoredBase !== undefined,
      );
      const spelling = (query ?? plan)?.spelling;
      parts.tables[source.sourceID] = {
         kind: "view",
         ...plannedFacts(source, args.modelPath),
         definition: writtenAs(source),
         ...(spelling ? { spelling } : {}),
         ...(overStoredBase ? { overStoredBase } : {}),
         ...(unusableUpstream ? { unusableUpstream } : {}),
         ...(generated.overStoredOriginals.has(source.sourceID)
            ? { readsOriginals: true as const }
            : {}),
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
           { def: runTarget, sourceID: query.sourceID ?? source.sourceID },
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
   // A typed `query_metadata` value on a query's note is the near-miss
   // scan's line (typedQueryMetadataFindings), never a second one here.
   const typedAt = locationsOf(
      typedQueryMetadataFindings(modelDefOf(args.malloyModel)),
   );
   for (const query of queries) {
      for (const finding of persistQueryKeyFindings(query, args.modelPath)) {
         addAnnotationFinding(parts, finding);
      }
      const invalid = persistQueryInvalidFindings(query, args.modelPath);
      for (const finding of invalid) {
         if (
            typedQueryMetadataRefusal(finding) &&
            notesHold(query.notes, typedAt)
         ) {
            continue;
         }
         addAnnotationFinding(parts, finding);
      }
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
export function addAccessReads(
   parts: BuildPlanParts,
   malloyModel: MalloyModel,
): void {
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
      /** The folder the package's URLs are under. */
      packagePath: string;
      /** The folder its files are in, when that is another one. */
      folder?: string;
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
       * The contract bound for a table, which judges an extension's build
       * over a pair-table parent at plan; absent, it is judged at build.
       */
      boundTableContract?: BoundTableContract;
      /** The caller adds the access reads itself, once it knows that a table is planned. */
      withoutAccessReads?: true;
      /** What builds the tables, and nothing that is only told of the file. */
      buildSourcesOnly?: true;
   },
): Promise<void> {
   const isTold = !args.buildSourcesOnly;
   if (isTold && !args.withoutAccessReads) {
      addAccessReads(parts, args.malloyModel);
   }
   if (isTold) {
      addModelFreshnessFindings(parts, args.malloyModel, args.modelPath);
      await collectFileFindings(parts, args);
   }
   await collectGeneratedTables(parts, args);
   const authorDef = modelDefOfModel(args.malloyModel);
   if (isTold) {
      collectPersistLines(parts, args);
      addRefusedDeclarations(parts, authorDef, args.modelPath);
      const href = authorModelHref(args);
      const isOwnFile = (url: string | undefined) =>
         sameFile(url, href, args.folder);
      Object.assign(
         parts.sourceBases,
         declaredBases(authorDef, {
            folder: args.folder ?? args.packagePath,
            isOwnFile,
         }),
      );
      const declared = storedDeclarations(args.modelPath, authorDef).filter(
         ({ one }) =>
            !("sourceID" in one) || isOwnFile(parseSourceID(one.sourceID)?.url),
      );
      if (declared.length > 0) {
         parts.storedDeclarations[args.modelPath] = { url: href, declared };
      }
   }
   collectAddressReads(
      parts.addressReads,
      {
         contents: authorDef.contents,
         sourceRegistry: authorDef.sourceRegistry,
      },
      parts,
   );
}

/** Record what each refused declaration with no table writes of its freshness. */
function addRefusedDeclarations(
   parts: BuildPlanParts,
   modelDef: unknown,
   modelPath: string,
): void {
   const wanted = new Set(
      parts.annotationFindings.flatMap(({ refused }) =>
         refused &&
         !parts.tables[refused.sourceID] &&
         !parts.refusedDeclarations[refused.sourceID]
            ? [refused.sourceID]
            : [],
      ),
   );
   try {
      Object.assign(
         parts.refusedDeclarations,
         refusedDeclarationsOf(modelDef, wanted),
      );
   } catch (err) {
      // Left not known: what a warning says never costs the plan.
      reportPlanDiagnostic(
         "warn",
         "refused_freshness_unread",
         "Could not read the freshness of a model file's refused declarations; " +
            "their warnings say neverLive is not known",
         { modelPath, code: errorCodeOf(err) },
      );
   }
}

type CollectArgs = Parameters<typeof collectModelBuildPlan>[1];

/**
 * The omissions that stand for every source of a model file at `href` a
 * published version refused: the file, and its generated persisted-view and
 * rollup files.
 */
export function refusedFileOmissions(href: string): Omission[] {
   return [href, persistedViewCompanionHref(href), rollupFileOf(href)].flatMap(
      (file) => omittedFromFile(file, undefined, "model_refused"),
   );
}

/** The URL of the generated rollup file of the model file at `href`. */
function rollupFileOf(href: string): string {
   return (
      rollupCompanionURLOf(href)?.href ?? `${href}${ROLLUP_COMPANION_SUFFIX}`
   );
}

/**
 * The model file's own `## freshness` group (or
 * `## materialization.freshness`), which is no longer read: a table's
 * freshness is its own declaration, else the package default
 * (docs/freshness.md, §3.1). Reported as `freshness-key-unknown`, a
 * warning, so a file that still writes one is told rather than silently
 * ignored.
 */
function addModelFreshnessFindings(
   parts: BuildPlanParts,
   model: MalloyModel,
   modelPath: string,
): void {
   const tag = readNotesIfAny(ownModelNoteObjects(modelDefOf(model)), "");
   if (!tag) return;
   for (const path of [["freshness"], ["materialization", "freshness"]]) {
      if (!tag.has(...path)) continue;
      addAnnotationFinding(parts, {
         route: "materialize",
         outcome: "unservable",
         code: FRESHNESS_KEY_UNKNOWN_CODE,
         message:
            `## ${path.join(".")} is no longer read: a table's freshness is ` +
            `its own declaration, else materialization.freshness in ` +
            `publisher.json`,
         rewrite:
            "move it to each table's own #(materialize) (or #(rollup), " +
            "#(extract)) line, or to materialization.freshness in publisher.json",
         model: modelPath,
      });
   }
}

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
   ports: Pick<BuildPlanPackage, "boundTableContract">,
   shared: Pick<CollectArgs, "crossFileCompanions" | "keyCheckCompilers"> = {},
): CollectArgs {
   return {
      ...model,
      ...shared,
      // The files the plan generates are named beside the compiled ones.
      packagePath: COMPILE_ROOT,
      folder: model.packagePath,
      boundTableContract: ports.boundTableContract,
   };
}

/** The URL every source the model file declares carries after its `@`. */
function authorModelHref(
   args: Pick<CollectArgs, "packagePath" | "modelPath">,
): string {
   return pathToFileURL(path.resolve(args.packagePath, args.modelPath)).href;
}

/**
 * Whether two `file:` URLs name one file of the package in `folder`, however
 * the path was spelled (a symlinked directory, such as macOS's `/var` for
 * `/private/var`); a URL that is not a readable local file compares as text.
 */
function sameFile(
   a: string | undefined,
   b: string,
   folder: string = COMPILE_ROOT,
): boolean {
   if (a === undefined) return false;
   if (a === b) return true;
   try {
      return (
         fs.realpathSync(diskFile(folder, a)) ===
         fs.realpathSync(diskFile(folder, b))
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
      const { invalid: code } =
         table.kind === "view"
            ? refusalCodesOf(
                 isPersistedQuerySourceID(sourceID) ? "query" : "view",
                 table.spelling,
              )
            : refusalCodesOf(table.materialize ? "materialize" : "persist");
      return incrementalPolicyRejections([
         {
            sourceName: table.source.name,
            ...(table.modelPath ? { modelPath: table.modelPath } : {}),
            dialect: table.source.dialectName,
            declaration,
            invalidCode: code,
         },
      ]).map(
         (message): PackageAnnotationFinding => ({
            route: "@",
            outcome: "malformed",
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
 * A model file's own `#@` lines on its sources: each that does not parse, a
 * source whose `#@ persist` cannot be attributed (refused alone), and the
 * `#@ persist` keys a source reads as `#(materialize)`'s synonym, which warn
 * (persist_plan.ts); then each source it declares that is served through
 * another's table ({@link recordServedThroughFreshness}).
 */
function collectPersistLines(parts: BuildPlanParts, args: CollectArgs): void {
   const href = authorModelHref(args);
   const authorDef = modelDefOf(args.malloyModel);
   const contents = (authorDef.contents ?? {}) as Record<string, unknown>;
   for (const view of persistDirectiveViews(authorDef, (url) =>
      sameFile(url, href, args.folder),
   )) {
      const finding = persistRetired("view", view.at);
      addAnnotationFinding(parts, {
         ...finding,
         message: `#@ persist view "${view.sourceName} -> ${view.viewName}": ${finding.message}`,
         subject: `${view.sourceName} -> ${view.viewName}`,
         model: args.modelPath,
      });
   }
   for (const finding of persistLineFindings(
      contents,
      (url) => sameFile(url, href, args.folder),
      args.modelPath,
   )) {
      // Reported at debug: the finding is what an operator sees.
      if (finding.code === "persist-unparseable") {
         reportPlanDiagnostic(
            "debug",
            "persist_annotation_unparseable",
            "Persist annotation issue",
            {
               modelPath: args.modelPath,
               code: finding.code,
               severity: "error",
            },
         );
      }
      addAnnotationFinding(parts, finding);
   }
   recordServedThroughFreshness(parts, args, href, authorDef, contents);
}

/**
 * Record each source the model file at `href` declares that is served
 * through another's table rather than planned: it owns no table
 * (`tableOwnerOf` is `none`), and a source the materialize leg owns is
 * reached along its chain (an own `#@ -persist` opts out). It follows that
 * table's freshness; the keys it writes of its own are recorded for the
 * freshness checks, which fail the load on them
 * (`freshness-key-on-follower`).
 */
function recordServedThroughFreshness(
   parts: BuildPlanParts,
   args: Pick<CollectArgs, "modelPath" | "malloyModel" | "folder">,
   href: string,
   authorDef: unknown,
   contents: Readonly<Record<string, unknown>>,
   /** Only these sourceIDs (a dot-directory file's reached readers). */
   only?: ReadonlySet<string>,
): void {
   for (const [name, object] of Object.entries(contents)) {
      const def = object as
         | { sourceID?: unknown; type?: unknown; annotations?: unknown }
         | undefined;
      if (!def || typeof def !== "object") continue;
      const sourceID = def.sourceID;
      if (typeof sourceID !== "string" || def.type === "query") continue;
      const at = parseSourceID(sourceID);
      if (!at || at.name !== name || !sameFile(at.url, href, args.folder))
         continue;
      if (only && !only.has(sourceID)) continue;
      let owner: string | undefined;
      try {
         if (tableOwnerOf(def as never, contents) !== "none") continue;
         if (ownNotesOptOut(def.annotations)) continue;
         owner = materializeOwnerAlongChain(authorDef, sourceID);
      } catch {
         continue;
      }
      if (owner === undefined || owner === sourceID) continue;
      addOwnFreshnessFindings(
         parts,
         def.annotations,
         `Source "${name}"`,
         name,
         args.modelPath,
      );
      // Its own keys, which fail the load through the freshness checks
      // (`freshness-key-on-follower`). An
      // extension's annotations carry its base's notes too, which are the
      // base's declaration, not its own; and an extension that declares
      // nothing holds the very notes of the source it extends, which may
      // be another extension's keys (`declaredNotes`).
      const ownerDef = SourceMap.of(authorDef).node(owner)?.def as
         | { annotations?: unknown }
         | undefined;
      const inherited = new Set(ownNotes(ownerDef?.annotations).map(noteKey));
      const declared = new Set<unknown>(
         declaredNotes(def as NotedSourceDef, contents),
      );
      const mine = ownNotes(def.annotations).filter(
         (note) => declared.has(note) && !inherited.has(noteKey(note)),
      );
      const own = tagFreshnessLayer(
         (mine.length > 0 ? readNotesIfAny(mine, "@") : undefined) as
            | ReadableTag
            | undefined,
      );
      parts.servedThroughFreshness[sourceID] = {
         owner,
         freshness: Object.keys(own).length > 0 ? own : null,
         name,
         modelPath: args.modelPath,
      };
   }
}

/**
 * A source served through its base's table writes its own `#@ freshness`
 * group, which no route reads as a declaration of its own: a value in it the
 * grammar refuses (`freshnessValueProblem`) is a `persist-invalid` finding,
 * so it fails the publish and the load as on the base. Its own notes only:
 * the base's line is checked where the base is planned.
 */
function addOwnFreshnessFindings(
   parts: BuildPlanParts,
   annotations: unknown,
   /** The source as the message names it. */
   what: string,
   name: string,
   modelPath: string,
): void {
   const tag = ownAtTag(annotations);
   if (!tag) return;
   const group = routeGroup(tag, "freshness");
   const problem = group ? freshnessValueProblem(group) : undefined;
   if (problem !== undefined) {
      addAnnotationFinding(parts, {
         route: "@",
         outcome: "malformed",
         code: PERSIST_INVALID_CODE,
         message: `${what} is invalid: \`#@\` ${problem}`,
         subject: name,
         model: modelPath,
      });
   }
}

/** The `#@` tag a source's own notes write, or undefined when they write none. */
function ownAtTag(annotations: unknown): ReturnType<typeof readNotesIfAny> {
   const own = ownNotes(annotations);
   return own.length > 0 ? readNotesIfAny(own, "@") : undefined;
}

/** Whether a source's own notes opt it out of a stored table (`#@ -persist`). */
function ownNotesOptOut(annotations: unknown): boolean {
   return routeDeletesKey(
      ownNotes(annotations).flatMap((note) => {
         const text = (note as { text?: unknown })?.text;
         return typeof text === "string" ? [text] : [];
      }),
      "@",
      "persist",
   );
}

/** A note by its text and where it is written, to tell one note from another. */
function noteKey(note: unknown): string {
   const n = note as {
      text?: unknown;
      at?: { url?: unknown; range?: { start?: { line?: unknown } } };
   };
   return [
      typeof n?.text === "string" ? n.text : "",
      String(n?.at?.url ?? ""),
      String(n?.at?.range?.start?.line ?? ""),
   ].join("\u0000");
}

/** A source's own notes: its block notes and its line notes. */
function ownNotes(annotations: unknown): readonly unknown[] {
   const { notes = [], blockNotes = [] } = (annotations ?? {}) as {
      notes?: readonly unknown[];
      blockNotes?: readonly unknown[];
   };
   return [...blockNotes, ...notes];
}

/**
 * A rollup over a stored base follows that base's table (docs/freshness.md,
 * §3.5): each freshness field it does not write itself, and its bound, are
 * the base entry's resolved ones. Its own keys are read into the plan, and
 * fail the load (`freshness-key-on-follower`). A rollup whose base the plan
 * does not hold (refused or omitted) resolves as over a live source.
 */
function followStoredBases(
   wireSources: Record<string, WirePersistSourcePlan>,
   tables: Readonly<Record<string, TablePlan>>,
   servedThrough: Readonly<Record<string, ServedThroughFreshness>>,
): void {
   for (const [id, entry] of Object.entries(wireSources)) {
      const base = storedBaseOf(tables[id], wireSources, servedThrough);
      if (!base) continue;
      const own = tables[id].rollup?.freshness ?? {};
      const window = own.window ?? base.freshness?.window ?? undefined;
      const fallback = own.fallback ?? base.freshness?.fallback ?? undefined;
      const max =
         own.max !== undefined
            ? freshnessWindowSeconds(own.max)
            : base.freshnessMaxSeconds;
      const { freshnessMaxSeconds: _max, ...rest } = entry;
      wireSources[id] = {
         ...rest,
         freshness:
            window === undefined && fallback === undefined
               ? null
               : {
                    ...(window !== undefined ? { window } : {}),
                    ...(fallback !== undefined ? { fallback } : {}),
                 },
         ...maxField(max),
      };
   }
}

/**
 * The planned entry of a rollup's stored base, or undefined: its base's own
 * entry, or, for a base with no table of its own served through a stored
 * base's (an extension, `servedThrough`), that table's entry.
 */
function storedBaseOf(
   table: TablePlan | undefined,
   wireSources: Readonly<Record<string, WirePersistSourcePlan>>,
   servedThrough: Readonly<Record<string, ServedThroughFreshness>>,
): WirePersistSourcePlan | undefined {
   const baseID = table?.rollup?.baseSourceID;
   if (baseID === undefined) return undefined;
   const owner = wireSources[baseID] ? baseID : servedThrough[baseID]?.owner;
   return owner === undefined ? undefined : wireSources[owner];
}

/**
 * `neverLive` on every planned entry and refused source, derived from its
 * resolved (folded) `freshness.fallback`, never its kind
 * ({@link neverLiveOf}): the one place the plan attaches it.
 */
function markNeverLive(
   wireSources: Record<string, WirePersistSourcePlan>,
   refusedSources: Record<string, WireRefusedSource>,
): void {
   for (const [id, source] of Object.entries(wireSources)) {
      const { neverLive: _was, ...rest } = source;
      wireSources[id] = { ...rest, ...neverLiveOf(source.freshness) };
   }
   for (const [id, source] of Object.entries(refusedSources)) {
      const { neverLive: _was, ...rest } = source;
      refusedSources[id] = { ...rest, ...neverLiveOf(source.freshness) };
   }
}

/**
 * The `freshness` and `neverLive` of each refused source that has none: one
 * a refusal pass of {@link finishBuildPlan} dropped (an address that could
 * not be computed, an upstream not read, and the rest) is projected from
 * its finding, which carries neither. Read from the table as planned, so a
 * source declared `refuse` stays never live while it is refused. One refused
 * before its table was planned is judged by its declaration
 * ({@link CompiledBuildPlan.refusedDeclarations}), and a rollup by its
 * stored base too ({@link refusedRollupsFollowBases}). Returns the
 * sourceIDs whose freshness it could not resolve, so whether each is never
 * live is not known: the record's absent `neverLive` reads as false.
 */
function withRefusedFreshness(
   refusedSources: Record<string, WireRefusedSource> | undefined,
   plan: Pick<FinishedBuildPlan, "tables" | "addressReads" | "upstreamSchemas">,
   packageMaterialization: WirePackageMaterialization | null,
   declared: Readonly<Record<string, RefusedDeclaration>>,
): Set<string> {
   const unknown = new Set<string>();
   for (const [id, refused] of Object.entries(refusedSources ?? {})) {
      const table = plan.tables[id];
      if (refused.freshness !== undefined) continue;
      if (!table) {
         const own = declared[id];
         if (!own) {
            unknown.add(id);
            continue;
         }
         refusedSources![id] = {
            ...refused,
            ...neverLiveOf({
               fallback:
                  own.freshness.fallback ??
                  packageMaterialization?.freshness?.fallback,
            }),
         };
         continue;
      }
      // A source refused for an unread extract's address reads one no build
      // writes and no later read resolves, so it is never held: it is
      // answered from the extract, as in 0.27.
      if (
         refused.reason === "upstream_unread" &&
         plan.upstreamSchemas &&
         unreadOverExtract(unreadTablesOf(id, plan, plan.upstreamSchemas))
      ) {
         unknown.add(id);
         continue;
      }
      const freshness = resolveFreshness(
         table.source,
         packageMaterialization,
         table.rollup?.freshness,
      );
      // None declared, by it or by the package: it answers live.
      if (!freshness) continue;
      const { neverLive: _was, ...rest } = refused;
      refusedSources![id] = { ...rest, freshness, ...neverLiveOf(freshness) };
   }
   return unknown;
}

/**
 * Returns the refused rollups that hold the queries they would have answered
 * ({@link PackagePlan.heldRollups}), and sets the `neverLive` of each that writes no
 * fallback of its own: its stored base's, as a planned rollup's is ({@link followStoredBases}), whether
 * that base is planned or itself refused, and not known (`unknown`) when the
 * plan holds neither. Only `neverLive`: the record's `freshness` decides
 * whether its queries are refused ({@link heldRefused}), so it is left as it
 * was read, and one that is held is never live.
 */
function refusedRollupsFollowBases(
   refusedSources: Record<string, WireRefusedSource>,
   unknown: Set<string>,
   ctx: {
      sources: Readonly<Record<string, WirePersistSourcePlan>>;
      tables: Readonly<Record<string, TablePlan>>;
      declared: Readonly<Record<string, RefusedDeclaration>>;
      servedThrough: Readonly<Record<string, ServedThroughFreshness>>;
      omitted: (sourceID: string) => boolean;
      packageFallback: string | null | undefined;
   },
): Record<string, HeldRollup> {
   const held: Record<string, HeldRollup> = {};
   const ownerOf = (baseID: string) =>
      ctx.servedThrough[baseID]?.owner ?? baseID;
   /** Whether the base's rows are stored, or were to be. */
   const isStored = (baseID: string): boolean => {
      const owner = ownerOf(baseID);
      return (
         owner !== baseID ||
         ctx.sources[owner] !== undefined ||
         refusedSources[owner] !== undefined ||
         ctx.tables[owner] !== undefined ||
         ctx.omitted(owner)
      );
   };
   /** The base's, or undefined when it is not known. */
   const baseNeverLive = (baseID: string): boolean | undefined => {
      const owner = ownerOf(baseID);
      const base = ctx.sources[owner] ?? refusedSources[owner];
      if (base) {
         return unknown.has(owner) ? undefined : base.neverLive === true;
      }
      return isStored(baseID) ? undefined : ctx.packageFallback === "refuse";
   };
   for (const [id, refused] of Object.entries(refusedSources)) {
      if (unknown.has(id)) continue;
      const rollup = ctx.tables[id] ? ctx.tables[id].rollup : ctx.declared[id];
      if (rollup?.baseSourceID === undefined) continue;
      const { baseSourceID } = rollup;
      const fallback = rollup.freshness?.fallback ?? ctx.packageFallback;
      const { measure } = ctx.declared[id] ?? {};
      if (
         fallback === "refuse" &&
         !isStored(baseSourceID) &&
         UNDER_REFUSE[refused.reason] !== "answered"
      ) {
         held[id] =
            ctx.tables[id] || measure === undefined
               ? {}
               : { measure: { baseSourceID, name: measure } };
      }
      if (rollup.freshness?.fallback !== undefined) continue;
      const neverLive =
         heldRefused({ ...refused, origin: "rollup" }) ||
         baseNeverLive(baseSourceID);
      if (neverLive === undefined) unknown.add(id);
      const { neverLive: _was, ...rest } = refused;
      refusedSources[id] = { ...rest, ...(neverLive ? { neverLive } : {}) };
   }
   return held;
}

/** A plan entry's `freshnessMaxSeconds`, present only when declared. */
function maxField(max: number | undefined): { freshnessMaxSeconds?: number } {
   return max !== undefined ? { freshnessMaxSeconds: max } : {};
}

/**
 * The findings of the stored sources (`#(materialize)` or its `#@ persist`
 * synonym) the model reaches in a file under a dot-directory, read in that
 * file's own compile. No model list holds such a file, so nothing plans
 * them: each valid one warns `materialize-not-built`, is refused
 * `dot_directory`, and is answered live. An extension or downstream over it
 * is refused. A reached source served through a stored table still votes its
 * freshness into it. Its lines are still validated as a model's own are: a
 * malformed one (both annotations on one source, an invalid key) fails the
 * load, and its `#@` line findings (deprecated keys, a line that does not
 * parse) are reported.
 */
async function dotDirectoryFindings(
   parts: BuildPlanParts,
   args: Pick<
      CollectArgs,
      "malloyModel" | "packagePath" | "getRuntime" | "folder"
   >,
): Promise<void> {
   const authorDef = modelDefOf(args.malloyModel);
   const files = new Map<string, { modelPath: string; ids: Set<string> }>();
   for (const node of SourceMap.of(authorDef).nodes()) {
      const at = parseSourceID(node.sourceID);
      if (!at || !at.url.startsWith("file:")) continue;
      let relative: string;
      try {
         relative = path.relative(args.packagePath, fileURLToPath(at.url));
      } catch {
         continue;
      }
      if (stepsOutside(relative) || !underDotDirectory(relative)) continue;
      const file = files.get(at.url) ?? {
         modelPath: relative.split(path.sep).join("/"),
         ids: new Set<string>(),
      };
      files.set(at.url, file);
      file.ids.add(node.sourceID);
   }
   for (const [href, file] of files) {
      let model: MalloyModel;
      try {
         model = (
            await GeneratedFiles.over(args.getRuntime).compile(new URL(href))
         ).model;
      } catch (error) {
         // Said, so a missing warning, validation or freshness vote is never
         // silent; nothing there is planned either way.
         reportPlanDiagnostic(
            "warn",
            "companion_failed",
            "A dot-directory file a model reaches did not compile on its own; its stored sources' warnings, line checks and freshness votes are skipped",
            {
               modelPath: file.modelPath,
               code: errorCodeOf(error),
            },
         );
         continue;
      }
      const def = modelDefOf(model);
      const contents = (def.contents ?? {}) as Record<string, unknown>;
      // By identity: the reached sources and those their chains refine there.
      const map = SourceMap.of(def);
      const reached = new Set<string>();
      for (const id of file.ids) {
         for (const up of map.refinementChain(id)) reached.add(up);
      }
      for (const finding of persistLineFindings(
         contents,
         (url) => sameFile(url, href, args.folder),
         file.modelPath,
         reached,
      )) {
         addAnnotationFinding(parts, finding);
      }
      // Its reached sources served through a stored source's table vote
      // their freshness into it, as a model's own do.
      recordServedThroughFreshness(
         parts,
         { modelPath: file.modelPath, malloyModel: model, folder: args.folder },
         href,
         def,
         contents,
         file.ids,
      );
      const declared = planModelMaterialize(
         contents,
         (url) => sameFile(url, href, args.folder),
         (def.givens ?? {}) as Record<string, unknown>,
      );
      const malformed = new Set<string>();
      for (const r of declared.refused) {
         if (!reached.has(r.sourceID)) continue;
         if (!("malformed" in r.outcome)) continue;
         malformed.add(r.sourceID);
         addAnnotationFinding(parts, refusalFinding(r, file.modelPath));
      }
      // Every stored source the model reaches there, and every one a reached
      // source refines in that file (a base reached only through its
      // extension), warns once.
      for (const id of reached) {
         const at = parseSourceID(id);
         if (!at || !sameFile(at.url, href, args.folder)) continue;
         const source = map.node(id)?.def as
            | Parameters<typeof tableOwnerOf>[0]
            | undefined;
         if (!at || !source || malformed.has(id)) continue;
         if (tableOwnerOf(source, contents) !== "materialize") continue;
         // No build source to judge its incremental keys by later.
         const incoherent = incoherentIncrementalReason(source, contents);
         if (incoherent !== undefined) {
            addAnnotationFinding(
               parts,
               refusalFinding(
                  materializeRefusal(
                     { sourceName: at.name, sourceID: id },
                     incoherent,
                     { malformed: MATERIALIZE_INVALID_CODE },
                  ),
                  file.modelPath,
               ),
            );
            continue;
         }
         addAnnotationFinding(
            parts,
            refusalFinding(
               materializeRefusal(
                  { sourceName: at.name, sourceID: id },
                  `${DOT_DIRECTORY_UNPLANNED}; move its file out of the dot-directory to store it`,
                  { refused: "dot_directory" },
               ),
               file.modelPath,
            ),
         );
      }
   }
}

/**
 * The sourceID of each source in `authorDef` whose own notes hold one of
 * `findings`' locations: the source each finding is about, by its ID.
 */
function sourceIDsNoting(
   authorDef: ModelDef,
   findings: readonly { at?: DocumentLocation }[],
): Set<string> {
   const at = locationsOf(findings);
   const ids = new Set<string>();
   if (at.length === 0) return ids;
   for (const def of Object.values(authorDef.contents ?? {})) {
      const sourceID = (def as { sourceID?: unknown }).sourceID;
      if (typeof sourceID !== "string") continue;
      if (notesHold(notesOf(def), at)) ids.add(sourceID);
   }
   return ids;
}

/** The locations `findings` carry. */
function locationsOf(
   findings: readonly { at?: DocumentLocation }[],
): DocumentLocation[] {
   return findings.flatMap((f) => (f.at ? [f.at] : []));
}

/** An object's own notes (`annotations`), as a model definition carries them. */
function notesOf(def: unknown): ReturnType<typeof ownLevelNotes> {
   return ownLevelNotes(
      (def as { annotations?: Parameters<typeof ownLevelNotes>[0] })
         .annotations,
   );
}

/** Whether one of `notes` spans one of the locations `at`. */
function notesHold(
   notes: readonly { at?: DocumentLocation }[],
   at: readonly DocumentLocation[],
): boolean {
   return notes.some((note) =>
      at.some(
         (a) =>
            note.at !== undefined &&
            a.url === note.at.url &&
            a.range.start.line >= note.at.range.start.line &&
            a.range.start.line <= note.at.range.end.line,
      ),
   );
}

/**
 * The near-miss scan's typed `query_metadata` findings on `#(materialize)`
 * (old_key_forms.ts), each at its line with its rewrite: where one is, the
 * plan's own refusal of the same value says the same thing again, with
 * neither, so it is left out and the load fails with one line.
 */
function typedQueryMetadataFindings(
   authorDef: ModelDef,
): readonly { at?: DocumentLocation }[] {
   return modelAnnotationFindings(authorDef).filter(
      (f) =>
         f.code === QUERY_METADATA_INVALID_CODE && f.route === "materialize",
   );
}

/** Whether `finding` is a plan refusal the near-miss scan already reports. */
function typedQueryMetadataRefusal(finding: { code?: string }): boolean {
   return finding.code === QUERY_METADATA_INVALID_CODE;
}

/** What a load is told of the file's own lines, whatever tables it plans. */
async function collectFileFindings(
   parts: BuildPlanParts,
   { modelPath, packagePath, malloyModel, getRuntime }: CollectArgs,
): Promise<void> {
   // The model's own load-failure lines, read off the author's model as the
   // load reads them (modelAnnotationFindings).
   {
      const authorDef = modelDefOf(malloyModel);
      parts.modelGateLines.nearMiss.push(
         ...nearMissGateLines(modelPath, modelAnnotationFindings(authorDef)),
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
   } = args;
   // Each leg is contained: its throw costs its own sources in this file.
   // The view and rollup legs read the materialize leg's stored bases, so
   // when it fails they are left out too, rather than planned as though
   // nothing were stored (which would build them from raw).
   const modelHref = authorModelHref(args);
   const leg = <T>(
      kind: "materialize" | "persisted_view" | "rollup",
      file: string,
      run: () => Promise<T>,
      /** The sources a failure omits, when known; else the whole file. */
      sourceIDs?: () => readonly string[],
   ) =>
      runContainedLeg(
         parts,
         {
            kind,
            file,
            caches: [crossFileCompanions, keyCheckCompilers].filter(
               (c): c is Map<string, never> => c !== undefined,
            ),
            ...(sourceIDs ? { sourceIDs } : {}),
         },
         run,
      );
   const viewFile = persistedViewCompanionHref(modelHref);
   const rollupFile = rollupFileOf(modelHref);
   let materialized: MaterializedBases | undefined;
   {
      const mat = await leg("materialize", modelHref, () =>
         collectGeneratedMaterialize(parts, {
            modelPath,
            packagePath,
            getRuntime,
            malloyModel,
            materializer,
            runtime: args.runtime,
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
      await dotDirectoryFindings(parts, args);
      materialized = await withOtherFileBases(mat.value, args);
      // `#@ persist` on a view, under the same switch.
      const views = await leg("persisted_view", viewFile, () =>
         collectGeneratedPersistedViews(parts, {
            modelPath,
            packagePath,
            getRuntime,
            malloyModel,
            materializer,
            ...(materialized ? { materialized } : {}),
         }),
      );
      recordLegOutcome(parts, views, modelPath);
   }
   // Rollups: `#(rollup)` declarations. A model declaring only rollups needs no persistence flag.
   const rollups = await leg("rollup", rollupFile, () =>
      collectGeneratedRollups(parts, {
         modelPath,
         packagePath,
         getRuntime,
         modelDef: modelDefOf(malloyModel),
         materialized,
      }),
   );
   recordLegOutcome(parts, rollups, modelPath);
}

/**
 * `materialized` with the `#(materialize)` companions of the other model
 * files whose stored sources a source or query this model declares reaches
 * (a rollup or persisted view over a base imported from another file), so
 * its downstreams build over those tables too. A failure leaves them out,
 * and those downstreams name the base's file unplanned.
 */
async function withOtherFileBases(
   materialized: MaterializedBases | undefined,
   args: CollectArgs,
): Promise<MaterializedBases | undefined> {
   const modelDef = modelDefOf(args.malloyModel);
   const own = overlayKey(authorModelHref(args));
   const map = SourceMap.of(modelDef);
   const files = new Set<string>();
   for (const entry of Object.values(modelDef.contents ?? {})) {
      const at = (entry as { location?: { url?: unknown } }).location?.url;
      if (typeof at !== "string" || overlayKey(at) !== own) continue;
      // Each stored upstream this model's compile can attribute, and each
      // other file a reached source is declared in: this model's compile
      // cannot attribute the notes of a source it reaches only through
      // another file's import, so that file's own compile (one per package,
      // shared) decides what it plans.
      const ids = [
         ...reachedUpstreams(entry, modelDef, map).map((u) => u.sourceID),
         ...reachedSourceIDsOf(entry, modelDef, map),
      ];
      for (const id of ids) {
         const url = parseSourceID(id)?.url;
         if (url === undefined || overlayKey(url) === own) continue;
         try {
            files.add(path.resolve(fileURLToPath(url)));
         } catch {
            // Not a local file: never a package model.
         }
      }
   }
   if (files.size === 0) return materialized;
   // One cache for the companions and the reach read off them, so the
   // reach never comes back empty for want of a shared map.
   const companions: CrossFileCompanions =
      args.crossFileCompanions ?? new Map();
   const others = new Map<string, OtherFileBases>();
   const reach = new Map<string, string[]>();
   const unplannedStored = new Set<string>();
   // Each file a reached source's own compile reaches in turn, until none is
   // new: a stored base reached only through another file's refinement
   // (`m` imports `b`, whose source extends `a`'s) is declared in a file
   // this model's compile cannot attribute, so that file's own companion
   // decides what it plans, and the downstream refuses to recompute it.
   for (let frontier = [...files]; frontier.length > 0; ) {
      for (const [file, bases] of await otherFileBases(
         { ...args, crossFileCompanions: companions },
         frontier,
      ).catch(() => new Map<string, never>())) {
         others.set(file, bases);
      }
      const next = new Set<string>();
      for (const [id, ids] of await crossFileReach(
         companions,
         frontier,
         unplannedStored,
      )) {
         reach.set(id, ids);
         for (const reached of ids) {
            const file = packageFileOf(reached, args.packagePath);
            if (file !== undefined && !files.has(file)) next.add(file);
         }
      }
      for (const file of next) files.add(file);
      frontier = [...next];
   }
   if (others.size === 0 && unplannedStored.size === 0) return materialized;
   return {
      plans: materialized?.plans ?? [],
      files: materialized?.files ?? new Map(),
      others,
      crossFileReach: reach,
      ...(unplannedStored.size > 0 ? { unplannedStored } : {}),
   };
}

/** The local package file a sourceID is declared in, or undefined. */
function packageFileOf(id: string, packagePath: string): string | undefined {
   const url = parseSourceID(id)?.url;
   if (url === undefined) return undefined;
   try {
      const file = path.resolve(fileURLToPath(url));
      return stepsOutside(path.relative(packagePath, file)) ? undefined : file;
   } catch {
      return undefined;
   }
}

/** Project the compiled plan into the trimmed wire BuildPlan. */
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
      | "persistedViews"
      | "persistedQueries"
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
            authorNameOfPlanned(compiled, sourceID),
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

   refuseDatabaseTablesSharedWithARefusal(
      compiled,
      verdicts,
      wireSources,
      refusedSources,
   );
   followStoredBases(
      wireSources,
      compiled.tables,
      compiled.servedThroughFreshness ?? {},
   );
   markNeverLive(wireSources, refusedSources);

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
   annotationFields: AnnotationFields,
   sourceEntityId: string,
   packageMaterialization: WirePackageMaterialization | null | undefined,
   upstreamSchemaReadings: UpstreamSchemaReadings | undefined,
   authorName?: string,
): WirePersistSourcePlan {
   const { source, rollup, modelPath } = table;
   return {
      name: source.name,
      ...(authorName !== undefined ? { authorName } : {}),
      ...(rollup?.authorTableName !== undefined
         ? { authorTableName: rollup.authorTableName }
         : {}),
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
      addressScheme: STORED_ADDRESS_SCHEME,
      sql: addressSQL(source),
      // Verbatim; the resolved declaration is deliberately not a wire field
      // (see resolveIncrementalDeclaration).
      refresh: annotationFields.refresh ?? null,
      freshness: resolveFreshness(
         source,
         packageMaterialization,
         rollup?.freshness,
      ),
      ...maxField(declaredFreshnessMaxSeconds(source, rollup?.freshness)),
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
   };
}

/**
 * The name a planned persisted view's or named query's author wrote, as a
 * refusal names it (`persistedResultSubject`): `<source> -> <view>` for a
 * view, the query's name for a query; undefined for any other source, and
 * for a view whose names the plan does not hold.
 */
function authorNameOfPlanned(
   compiled: Pick<CompiledBuildPlan, "persistedViews" | "persistedQueries">,
   sourceID: string,
): string | undefined {
   const view = compiled.persistedViews?.[sourceID];
   if (view) return viewSubject(view);
   return compiled.persistedQueries?.[sourceID]?.queryName;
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
      ([id, s]) => !isRollupOrigin(s.origin) && v1(id),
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
      if (finding.outcome !== "unservable" || key === undefined) {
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
         ...(key.reason === "extract_reader_stored" && finding.at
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
 * ({@link rewrittenNames}, invalid), an author collision
 * ({@link collidingMaterialize}, invalid whatever else is wrong with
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
       * ({@link missingContainers}), and the location of each dataset a
       * BigQuery build reads ({@link spanningLocations}); absent, none is
       * checked.
       */
      targetContainers?: TargetContainerReadings;
      /**
       * The plan is a published version's: what `targetContainers` finds is
       * a warning ({@link targetWarnings}) and refuses nothing, so the
       * version's plan never depends on what its database holds.
       */
      warnOfTargets?: boolean;
      connections: Map<string, MalloyConnection>;
      /** The package names its tables per version (`scope: "version"`). */
      versionScoped: boolean;
      /**
       * The stored sources over extract readers the package's extract scan
       * found ({@link extractReaderStored}); none when absent.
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
      /**
       * What the tables' text addresses read of the package
       * ({@link textAddressesOf}); absent, none is computed.
       */
      storedAddress?: StoredAddressInputs;
   },
): FinishedBuildPlan {
   const plan = {
      ...(ctx.versionScoped ? { versionScoped: true } : {}),
      ...parts,
      // A downstream's edges to the tables it is computed from, which its
      // companion's own targets do not name, and a `#(materialize)` table's
      // to each persisted table its build reads that Malloy's targets drop.
      builds: withReadEdges(
         parts.builds,
         parts.tables,
         (table, upstreamID, reads) =>
            buildReadsTable(
               {
                  tables: parts.tables,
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
   // Each table's text address, computed once before the folds group
   // them, and again with the folds for the tables a fold moves.
   const unfolded = ctx.storedAddress
      ? textAddressesOf(plan, ctx.storedAddress)
      : {};
   const tableFolds = foldDistinctTableNames({ ...plan, unfolded });
   const textAddresses =
      ctx.storedAddress && Object.keys(tableFolds).length > 0
         ? textAddressesOf({ ...plan, tableFolds }, ctx.storedAddress)
         : unfolded;
   const full = {
      ...plan,
      tableFolds,
      textAddresses,
      addresses: planAddresses({ ...plan, tableFolds, textAddresses }),
   };
   type Full = typeof full;
   const refusingTargets = ctx.warnOfTargets ? undefined : ctx.targetContainers;
   let misreading: ReadonlySet<string> = new Set();
   const applied = applyRefusals<Full>(full, [
      rewrittenNames,
      collidingMaterialize,
      (p) => extractReaderStored(p, ctx.extractReaderStored ?? []),
      (p) => upstreamUnread(p, ctx.storedAddress),
      (p) => missingContainers(p, refusingTargets),
      (p) => spanningLocations(p, refusingTargets),
      ...(ctx.keepIncrementalUnbuildable ? [] : [incrementalUnbuildable]),
      unusableUpstreams,
      (p) => {
         const refusals = misreadUpstreams(p);
         misreading = refusals.dropped;
         return refusals;
      },
      // After every refusal that names what to change: a table with no
      // text address is refused whatever else holds.
      untextable,
      // Every table and edge before any refusal dropped one, so a
      // downstream of a source refused above still names it.
      (p) => overMissingUpstreams(p, full),
   ]);
   const finished =
      misreading.size > 0
         ? {
              ...applied,
              misreading: withDownstreams(misreading, full, applied),
           }
         : applied;
   if (!ctx.warnOfTargets) return finished;
   return {
      ...finished,
      annotationFindings: [
         ...finished.annotationFindings,
         ...targetWarnings(finished, ctx.targetContainers),
      ],
   };
}

/**
 * What {@link missingContainers} and {@link spanningLocations} would refuse,
 * as warnings on sources the plan keeps: each under its mechanism's
 * `*-not-built` code and the same `reason`, with no refusal record. The
 * build checks the container again before it writes anything.
 */
function targetWarnings(
   compiled: Omit<FinishedBuildPlan, "connections">,
   readings: TargetContainerReadings | undefined,
): PackageAnnotationFinding[] {
   const why = "since a run that builds it fails";
   return [
      ...missingContainers(compiled, readings, why).findings,
      ...spanningLocations(compiled, readings, why).findings,
   ].map(({ refused, ...finding }) => ({
      ...finding,
      ...(refused
         ? { reason: refused.reason, plannedSourceID: refused.sourceID }
         : {}),
   }));
}

/** One refusal pass of {@link finishBuildPlan}, over the plan the passes before it left. */
type RefusalPass<T> = (plan: T) => Refusals & {
   missingContainers?: Record<string, TargetContainer>;
};

/**
 * The plan less what each pass refuses, applied in order: each pass reads
 * the plan the passes before it left, with their findings added.
 */
function applyRefusals<T extends Omit<FinishedBuildPlan, "connections">>(
   plan: T,
   passes: readonly RefusalPass<T>[],
): T {
   return passes.reduce((current, pass) => {
      const { findings, dropped, missingContainers, omitted, unomitted } =
         pass(current);
      if (dropped.size === 0) return current;
      const withdrawn =
         unomitted && unomitted.size > 0
            ? {
                 ...current,
                 omittedSources: (current.omittedSources ?? []).filter(
                    (o) => !("sourceID" in o) || !unomitted.has(o.sourceID),
                 ),
              }
            : current;
      const without = {
         ...withoutSources(withdrawn, findings, dropped),
         refusedTables: {
            ...current.refusedTables,
            ...Object.fromEntries(
               [...dropped]
                  .filter((id) => current.tables[id] !== undefined)
                  .map((id) => [id, current.tables[id]]),
            ),
         },
      };
      // Left out without a refusal: the plan says it could not plan them.
      const kept =
         omitted && omitted.size > 0
            ? {
                 ...without,
                 omittedSources: [
                    ...(without.omittedSources ?? []),
                    ...[...omitted].map(([sourceID, reason]) => ({
                       sourceID,
                       reason,
                    })),
                 ],
              }
            : without;
      return missingContainers
         ? {
              ...kept,
              missingContainers: {
                 ...kept.missingContainers,
                 ...missingContainers,
              },
           }
         : kept;
   }, plan);
}

/**
 * Refuse, as `upstream_table_unusable`, each table the plan found it cannot
 * build over its upstream's table (`TablePlan.unusableUpstream`). One judged
 * from a pair-table parent's bound contract is applied by the run instead,
 * which refuses it unless it rebuilds the parent first (instructed_build.ts,
 * `assertPairLeafKeysOfParent`).
 */
function unusableUpstreams(
   compiled: Omit<FinishedBuildPlan, "connections">,
): Refusals {
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
   for (const [sourceID, table] of Object.entries(compiled.tables)) {
      if (
         table.unusableUnlessParentRebuilt ||
         table.unusableUpstream === undefined
      ) {
         continue;
      }
      const why = `${table.unusableUpstream}; ${NEVER_RECOMPUTED}`;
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
   return { findings, dropped };
}

/**
 * Refuse, as `upstream_table_unusable`, each table whose build would save another value
 * from an upstream's table than live gives ({@link misreadOf}).
 */
function misreadUpstreams(
   compiled: Omit<FinishedBuildPlan, "connections">,
): Refusals {
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
   for (const [sourceID, read] of tablesBuildsRead(compiled)) {
      const table = compiled.tables[sourceID];
      for (const id of read) {
         const upstream = compiled.tables[id];
         // One that is refused takes this one with it ({@link overMissingUpstreams}).
         const why = upstream && id !== sourceID && misreadOf(table, upstream);
         if (!why) continue;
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
   return { findings, dropped };
}

/** Why the build of `table` would save another value from the table of `upstream`, if so. */
function misreadOf(table: TablePlan, upstream: TablePlan): string | undefined {
   const name = `'${upstream.source.name}'`;
   const field = redeclaredInBuild(table.definition, upstream.definition);
   if (!field) return summedByJoin(table, upstream, name);
   // malloy-text: a message naming the author's own field, never compiled
   const read = field === true ? "a field" : `\`${field}\``;
   return (
      `it reads ${read} of ${name}, which reads a name that is declared again ` +
      `where it is read, and the table of ${name} holds it as it was before; ` +
      `declare ${field === true ? "that field" : read} again there too, or give ` +
      `the new definition another name`
   );
}

/**
 * {@link misreadOf} where the build sums a column of `upstream` once per row of a join:
 * its table holds the column once per row of the source, and so gives another sum. Only
 * a source whose `#(materialize)` names `inline=` stores what it reads from a join.
 */
function summedByJoin(
   { definition }: TablePlan,
   upstream: TablePlan,
   name: string,
): string | undefined {
   if (!upstream.materialize?.inline?.length) return undefined;
   const stored = upstream.definition?.def;
   const field =
      !definition?.def ||
      !stored ||
      storedSumByJoin(
         definition.def as SourceDef,
         definition.modelDef,
         stored as SourceDef,
      );
   if (!field) return undefined;
   // malloy-text: a message naming the author's own field, never compiled
   return (
      `it sums or averages ${field === true ? "a field" : `\`${field}\``}, which ` +
      `${name} reads from a join, once per row of that join, and the table of ` +
      `${name} holds it once per row of ${name}; take the \`inline=\` off ` +
      `${name}, or write the aggregate through the join`
   );
}

/**
 * `misreading`, which {@link misreadUpstreams} refused, and each table of `full` refused
 * for want of one of them alone ({@link CompiledBuildPlan.misreading}).
 */
function withDownstreams(
   misreading: ReadonlySet<string>,
   full: Omit<FinishedBuildPlan, "connections">,
   left: Omit<FinishedBuildPlan, "connections">,
): string[] {
   const all = new Set(misreading);
   const isRefused = (id: string) => left.tables[id] === undefined;
   const reads = tablesBuildsRead(full);
   for (let before = -1; before !== all.size; ) {
      before = all.size;
      for (const id of Object.keys(full.tables).filter(isRefused)) {
         const refused = (reads.get(id) ?? []).filter(
            (read) => read !== id && isRefused(read),
         );
         if (refused.length > 0 && refused.every((read) => all.has(read))) {
            all.add(id);
         }
      }
   }
   return [...all].sort();
}

/** Why a downstream refused over its upstreams' tables is not built otherwise. */
const NEVER_RECOMPUTED =
   "a downstream is never built by recomputing its upstreams from raw";

/**
 * Whether `table`'s build SQL reads the table of the planned upstream at
 * `upstreamID`, rendered with that upstream's table in its manifest. A
 * render that fails reads it (fail closed). A persisted source's edge may be
 * a join only its read applies, which its build never reads: the plan's
 * refusals and simulation's prediction (simulated_build.ts) both ask this.
 */
function buildReadsTable(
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
   const probe = "publisher_placement_probe";
   try {
      const manifest = new Manifest();
      const enter = (id: string, tableName: string) => {
         const entered = compiled.tables[id];
         if (!entered) return;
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
 * The planned tables that each table's build reads, sorted, by sourceID, as
 * {@link overMissingUpstreams} counts them. A table whose build reads none has
 * no entry.
 */
export function tablesBuildsRead(
   compiled: Omit<FinishedBuildPlan, "connections">,
): ReadonlyMap<string, string[]> {
   const edges = edgesBySourceID(compiled.builds);
   return new Map(
      Object.entries(compiled.tables).flatMap(([sourceID, table]) => {
         const read =
            table.kind === "view" || table.kind === "rollup"
               ? (table.overStoredBase?.upstreamSourceIDs ?? [])
               : (edges.get(sourceID) ?? []).filter((id) =>
                    buildReadsTable(compiled, table, id),
                 );
         return read.length > 0
            ? [[sourceID, [...new Set(read)].sort()] as const]
            : [];
      }),
   );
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
function overMissingUpstreams(
   compiled: Omit<FinishedBuildPlan, "connections">,
   full: Omit<FinishedBuildPlan, "connections">,
): Refusals {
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
   // Left out because its upstream check could not finish (a pass above, or
   // this one): a downstream of it is left out the same way, never refused.
   const incomplete = new Map<string, string>();
   const upstreamIncomplete = omittedIn(
      compiled.omittedSources ?? [],
      UPSTREAM_CHECK_INCOMPLETE,
   );
   // Left out as incomplete by a pass above (its own upstream read turned
   // away): still refused here when an upstream of it is refused, so a
   // refusal is never masked by an incomplete check; its omission is then
   // withdrawn (`unomitted`).
   const omittedEarlier = Object.entries(full.tables).filter(
      ([id]) => compiled.tables[id] === undefined && upstreamIncomplete(id),
   );
   const earlier = new Set(omittedEarlier.map(([id]) => id));
   const unomitted = new Set<string>();
   let changed = true;
   while (changed) {
      changed = false;
      for (const [sourceID, table] of [
         ...Object.entries(compiled.tables),
         ...omittedEarlier,
      ]) {
         // One left out as incomplete is looked at again: an upstream refused
         // since refuses it, and a refusal is never masked by an incomplete
         // check of another upstream.
         if (dropped.has(sourceID) && !incomplete.has(sourceID)) continue;
         let incompleteUpstream = false;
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
            if (
               !refusedHere &&
               (upstreamIncomplete(upstreamID) || incomplete.has(upstreamID))
            ) {
               incompleteUpstream = true;
               continue;
            }
            incomplete.delete(sourceID);
            dropped.add(sourceID);
            if (earlier.has(sourceID)) unomitted.add(sourceID);
            changed = true;
            const name =
               upstream?.source.name ??
               parseSourceID(upstreamID)?.name ??
               upstreamID;
            findings.push(
               notBuiltFinding(
                  earlier.has(sourceID) ? full : compiled,
                  sourceID,
                  UPSTREAM_TABLE_UNUSABLE_REASON,
                  overUnusableUpstream(name, why),
               ),
            );
            incompleteUpstream = false;
            break;
         }
         // No upstream refused it: left out unrefused while one's check is
         // incomplete.
         if (
            incompleteUpstream &&
            !dropped.has(sourceID) &&
            !earlier.has(sourceID)
         ) {
            dropped.add(sourceID);
            incomplete.set(sourceID, UPSTREAM_CHECK_INCOMPLETE);
            changed = true;
         }
      }
   }
   return { findings, dropped, omitted: incomplete, unomitted };
}

/** Why a table is not built over the table of `upstream`, which `why` keeps from being built. */
export const overUnusableUpstream = (upstream: string, why: string) =>
   `its upstream '${upstream}' declares a persisted table, but ${why}, ` +
   "and a downstream is never built by recomputing its upstream from raw";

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
      else files.add(overlayKey(o.file));
   }
   return (sourceID) => {
      if (ids.has(sourceID)) return true;
      const url = parseSourceID(sourceID)?.url;
      return url !== undefined && files.has(overlayKey(url));
   };
}

/** The connections of `builds`, and the digest that Malloy's keys hold of each. */
export async function planConnections(
   pkg: Pick<BuildPlanPackage, "getMalloyConnection">,
   builds: readonly { connectionName: string }[],
): Promise<{
   connections: Map<string, MalloyConnection>;
   connectionDigests: Record<string, string>;
}> {
   const connections = await resolvePackageConnections(
      pkg,
      builds.map((b) => b.connectionName),
   );
   const connectionDigests = await resolveConnectionDigests(
      connections,
      [...builds],
      (connectionName) =>
         reportPlanDiagnostic(
            "warn",
            "connection_digest_skipped",
            "Skipping connection digest; connection did not resolve",
            { connectionName },
         ),
   );
   return { connections, connectionDigests };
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
       * exist, and the datasets its BigQuery builds read, each once. Absent,
       * none is read and none is refused for it: a spec's.
       */
      readTargetContainers?: TargetContainerPlanReader;
      /**
       * The package's answers for the tables' text addresses
       * (`BuildPlanPackage.storedAddressPort`); absent, none is computed.
       */
      storedAddressPort?: StoredAddressPort;
   },
): Promise<FinishedBuildPlan> {
   const {
      getMalloyConnection,
      readUpstreamSchemas,
      readTargetContainers,
      storedAddressPort,
      ...finish
   } = ctx;
   const { connections, connectionDigests } = await planConnections(
      { getMalloyConnection },
      parts.builds,
   );
   const upstreamSchemas = readUpstreamSchemas
      ? await readUpstreamSchemas(
           planUpstreamTables(parts, storedAddressPort?.keepsUntyped),
        )
      : undefined;
   const containers = planTargetContainers(parts.tables);
   const targetContainers =
      readTargetContainers && containers.length > 0
         ? await readTargetContainers(containers)
         : undefined;
   const storedAddress = storedAddressPort
      ? await storedAddressInputsOf(storedAddressPort, parts, {
           connections,
           planProxiesAsHost: finish.planProxiesAsHost,
        })
      : undefined;
   return finishBuildPlan(parts, {
      ...finish,
      ...(storedAddress ? { storedAddress } : {}),
      connectionDigests,
      ...(upstreamSchemas ? { upstreamSchemas } : {}),
      ...(targetContainers ? { targetContainers } : {}),
      connections,
   });
}

/**
 * The port's answers for a plan's text addresses, settled: each
 * connection's stored identity, read from the connection as built (the
 * digest it falls back to the driver's, recorded before any fingerprint
 * replaced `getDigest`), and each package file a read names.
 */
export async function storedAddressInputsOf(
   port: StoredAddressPort,
   parts: BuildPlanParts,
   ctx: {
      connections: Map<string, MalloyConnection>;
      planProxiesAsHost?: boolean;
   },
): Promise<StoredAddressInputs> {
   const identities: Record<string, string> = {};
   for (const [name, connection] of ctx.connections) {
      try {
         identities[name] = port.connectionIdentity(name, connection);
      } catch {
         // No identity: its tables have no text address, never a guessed one.
      }
   }
   const packageFiles = new Map<string, readonly PackageFileData[]>();
   for (const { connectionName, handle } of packageFileCandidates(
      parts.addressReads,
   )) {
      const files = await port.packageFiles(connectionName, handle);
      if (files.length > 0) {
         packageFiles.set(JSON.stringify([connectionName, handle]), files);
      }
   }
   const { connectionIdentity: _i, packageFiles: _f, ...rest } = port;
   return { port: rest, identities, packageFiles };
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
 * `selfAssignTableName` reads it). None for a bare name, which lands in the
 * connection's default schema or dataset.
 */
function targetContainerOf(source: PersistSource): TargetContainer | undefined {
   const name = deriveAnnotationFields(source).name;
   const container = name ? containerOfTableName(name) : undefined;
   return container
      ? { connectionName: source.connectionName, container }
      : undefined;
}

/**
 * The datasets a BigQuery build of `source` reads on its connection, whose
 * locations {@link spanningLocations} compares. None on any other dialect,
 * or when its reads are unknown (an `.sql()` source).
 */
function readContainersOfSource(source: PersistSource): TargetContainer[] {
   return readContainersOf(source, upstreamTablesOf(source) ?? []);
}

/** The container `source`'s table is placed in, and those its BigQuery build reads. */
export function containersOfSource(source: PersistSource): {
   target?: TargetContainer;
   reads?: TargetContainer[];
} {
   const target = targetContainerOf(source);
   const reads = readContainersOfSource(source);
   return {
      ...(target ? { target } : {}),
      ...(reads.length > 0 ? { reads } : {}),
   };
}

/**
 * Every container the plan's database tables are placed in, and every
 * dataset a BigQuery build reads, distinct, in a stable order: what a plan
 * reads once per connection and container.
 */
function planTargetContainers(
   tables: Readonly<Record<string, { source: PersistSource }>>,
): TargetContainer[] {
   const out = new Map<string, TargetContainer>();
   for (const { source } of Object.values(tables)) {
      const target = targetContainerOf(source);
      if (target) out.set(targetContainerKey(target), target);
      for (const read of readContainersOfSource(source)) {
         out.set(targetContainerKey(read), read);
      }
   }
   return [...out.entries()]
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
      .map(([, t]) => t);
}

/**
 * Every table the plan's sources read ({@link askedTablesOf}), distinct, in a
 * stable order: what a load reads the catalog for.
 */
export function planUpstreamTables(
   { tables, addressReads }: Pick<BuildPlanParts, "tables" | "addressReads">,
   keepsUntyped: boolean | undefined,
): UpstreamTable[] {
   const out = new Map<string, UpstreamTable>();
   for (const [sourceID, { source }] of Object.entries(tables)) {
      for (const read of askedTablesOf(
         source,
         addressReads[sourceID],
         keepsUntyped,
      )) {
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
   const { refusalNotices } = projected;
   const plannedTables = { ...compiled.refusedTables, ...compiled.tables };
   const neverLiveUnknown = withRefusedFreshness(
      projected.plan?.refusedSources,
      { ...compiled, tables: plannedTables },
      materializationConfig,
      compiled.refusedDeclarations ?? {},
   );
   const heldRollups = refusedRollupsFollowBases(
      projected.plan?.refusedSources ?? {},
      neverLiveUnknown,
      {
         sources: projected.plan?.sources ?? {},
         tables: plannedTables,
         declared: compiled.refusedDeclarations ?? {},
         servedThrough: compiled.servedThroughFreshness ?? {},
         omitted: omittedIn(compiled.omittedSources),
         packageFallback: materializationConfig?.freshness?.fallback,
      },
   );
   const annotationFindings = projected.annotationFindings;
   const refusedPlan = settledRefusals(
      withRefusalOrigins(projected.plan, compiled.tables, refusalNotices),
      heldRollups,
   );
   const asOfBuild = asOfBuildOf(refusedPlan, compiled.tables);
   const plan = withAsOfBuild(refusedPlan, asOfBuild);
   const unplanned = unplannedOf(
      compiled.storedDeclarations,
      plan,
      { ...compiled, tables: plannedTables },
      materializationConfig?.freshness?.fallback,
   );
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
      persistedQueries: compiled.persistedQueries ?? {},
      refusalNotices,
      neverLiveUnknown: [...neverLiveUnknown].sort(),
      // Not written where there is none: the plan is saved with its version.
      ...(compiled.misreading?.length
         ? { misreading: compiled.misreading }
         : {}),
      refusedRollups: refusedRollupsOf(plan, compiled.tables),
      heldRollups,
      ...unplanned,
      sourceBases: basesReaching(
         compiled.sourceBases,
         new Set([
            ...Object.keys(plannedTables),
            ...Object.keys(plan?.refusedSources ?? {}),
            ...(unplanned.unplanned?.refusing ?? []).flatMap((one) =>
               "sourceID" in one ? one.sourceID : [],
            ),
            ...Object.keys(heldRollups).flatMap((id) => {
               const rollup =
                  plannedTables[id]?.rollup ??
                  compiled.refusedDeclarations?.[id];
               return rollup?.baseSourceID ?? [];
            }),
         ]),
      ),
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
      ...(compiled.missingContainers &&
      Object.keys(compiled.missingContainers).length > 0
         ? { missingContainers: { ...compiled.missingContainers } }
         : {}),
      freshnessFacts: freshnessFactsOf(
         compiled.tables,
         compiled.builds,
         compiled.servedThroughFreshness,
         Object.fromEntries(
            Object.entries(plan?.sources ?? {}).map(([id, e]) => [
               id,
               e.authorName ?? e.name,
            ]),
         ),
      ),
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
      const asOf = table.materialize
         ? table.materialize.buildReadsCurrentTime === true
         : storedAsOfBuild(table.source, table.kind);
      if (!asOf) continue;
      out[sourceID] = {
         name: table.source.name,
         ...(table.modelPath ? { modelPath: table.modelPath } : {}),
         reads: currentTimeReadsOf(table.source),
         ...(table.materialize ||
         (table.kind !== "rollup" && table.spelling === "materialize")
            ? { materialize: true as const }
            : {}),
      };
   }
   return out;
}

/** Each planned table as plain data: its compiled source and target left out. */
export function tablePlanDataOf(
   tables: Readonly<Record<string, TablePlan>>,
): Record<string, TablePlanData> {
   return Object.fromEntries(
      Object.entries(tables).map(([sourceID, table]) => {
         const {
            source,
            target: _target,
            overStoredBase,
            columnOrigins: _origins,
            definition: _definition,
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
export function compilerKeysOf(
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
function incrementalUnbuildable(
   compiled: Omit<FinishedBuildPlan, "connections">,
): Refusals {
   const declarations = collectIncrementalDeclarations(compiled.tables);
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
   // An author collision is invalid whatever else is wrong with the source:
   // a source sharing a table is left in for the collision check to judge.
   const shared = sharedTables(compiled);
   for (const [sourceID, declaration] of Object.entries(declarations)) {
      const source = compiled.tables[sourceID]?.source;
      if (!source || shared.has(sourceID)) continue;
      const view = persistedViewOf(compiled, source);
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
   return { findings, dropped };
}

/**
 * The compiled plan less every stored source the package's extract scan
 * found over an extract's reader: an extract's refresh would not rebuild its
 * table, so it is refused alone, under reason `extract_reader_stored`, with
 * its own mechanism's `*-not-built` warning and route
 * ({@link notBuiltOfMechanism}) on a load warning line `<file>:<line>:
 * [<code>] <message>`. It is not stored: a query on it runs over the
 * extract's copy, never the origin. The package keeps loading.
 */
function extractReaderStored(
   compiled: Omit<FinishedBuildPlan, "connections">,
   found: readonly ExtractReaderStoredSource[],
): Refusals {
   if (found.length === 0) return NO_REFUSALS;
   // By model and name together: two models may declare the same name.
   const byDeclaration = new Map(
      found.map((f) => [`${f.modelPath}\u0000${f.sourceName}`, f]),
   );
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
   for (const [sourceID, table] of Object.entries(compiled.tables)) {
      const { source, modelPath } = table;
      const view = persistedViewOf(compiled, source);
      // The stored source's declared name: its own, its #(materialize)'s,
      // its rollup's base's, its persisted view's source's, or its
      // persisted query's.
      // A persisted query's build source is `<query>__query`.
      const result = isPersistedResultSourceID(source.sourceID)
         ? resultOfBuildName(source.name)
         : undefined;
      const query = result?.leg === "query" ? result.queryName : undefined;
      const entry =
         [
            source.name,
            table.materialize?.sourceName,
            table.rollup?.baseSourceName,
            view?.sourceName,
            query,
         ]
            .filter((n): n is string => n !== undefined)
            .map((n) => byDeclaration.get(`${modelPath}\u0000${n}`))
            .find((f) => f !== undefined) ??
         // A persisted view the plan holds no names for may be one over a
         // reader: refused when its build source starts with that reader's
         // name, never left to build.
         (isPersistedViewSource(source) && !view
            ? found.find(
                 (f) =>
                    f.modelPath === modelPath &&
                    source.name.startsWith(`${f.sourceName}__`),
              )
            : undefined);
      if (!entry) continue;
      dropped.add(sourceID);
      findings.push({
         ...notBuiltOfMechanism(table, query !== undefined),
         outcome: "unservable",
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
               "database",
            ),
            // Its table is dropped here, before origins are read off it.
            origin: originOfTable(table.kind, sourceID),
         },
      });
   }
   return { findings, dropped };
}

/**
 * A stored table's own refusal warning code and the route it was declared
 * on, read off the one code table ({@link refusalCodesOf}): a persisted
 * view's or query's in the spelling it was declared with.
 */
export function notBuiltOfMechanism(
   table: Pick<TablePlan, "kind" | "materialize" | "source"> & {
      spelling?: "materialize";
   },
   persistedQuery: boolean,
): { route: string; code: string } {
   const { route, notBuilt } = refusalCodesOf(
      table.materialize
         ? "materialize"
         : table.kind === "rollup"
           ? "rollup"
           : persistedQuery
             ? "query"
             : isPersistedViewSource(table.source)
               ? "view"
               : "persist",
      table.spelling,
   );
   return { route, code: notBuilt };
}

/** The tables asked for `sourceID`'s build whose columns are not known ({@link isUnreadTable}). */
function unreadTablesOf(
   sourceID: string,
   { tables, addressReads }: Pick<FinishedBuildPlan, "tables" | "addressReads">,
   readings: UpstreamSchemaReadings,
   storedAddress?: StoredAddressInputs,
) {
   return askedTablesOf(
      tables[sourceID].source,
      addressReads?.[sourceID],
      storedAddress?.port.keepsUntyped,
   ).filter((t) => isUnreadTable(t, readings, storedAddress?.packageFiles));
}

/** Whether an unread table is an extract's address, which no build writes. */
function unreadOverExtract(unread: readonly { table: string }[]): boolean {
   return unread.some((t) => namesExtractAddress(t.table));
}

/** What answers a source over an extract's reader, in place of "live". */
const ANSWERED_FROM_EXTRACT =
   "so it is answered from the extract it reads (never from the extract's " +
   "origin), and fails until that extract is built";

/**
 * The compiled plan less every source a table of whose `reads` has no
 * reading ({@link isUnreadTable}: its catalog read failed, after the reader's
 * retries, and this process holds no earlier reading of it, or none was made
 * and it is not one of the package's files), each
 * refused alone as `upstream_unread` under its mechanism's `*-not-built`
 * warning naming the table. Its content address would fold an unknown
 * schema, which a later successful read moves, so it is neither built nor
 * served: it answers live, no run builds it, and a host's instruction for it
 * is refused, until a reload or a plan refresh reads the catalog and plans it
 * at its address. A table that is an extract's address is never read, since
 * no build writes it (a reader reads the extract's bound generation): a
 * source over it is never built, and is answered from the extract it reads.
 * A reading of what the catalog holds (`unparseable`, `not_found`,
 * `ambiguous`) is a stable fold and refuses nothing.
 */
function upstreamUnread(
   compiled: Omit<FinishedBuildPlan, "connections">,
   storedAddress?: StoredAddressInputs,
): Refusals {
   const readings = compiled.upstreamSchemas;
   if (!readings) return NO_REFUSALS;
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
   const omitted = new Map<string, string>();
   for (const sourceID of Object.keys(compiled.tables)) {
      const unread = unreadTablesOf(
         sourceID,
         compiled,
         readings,
         storedAddress,
      );
      if (unread.length === 0) continue;
      dropped.add(sourceID);
      // Every read this server's session broker turned away: the check did
      // not finish, which says nothing of the tables, so the source is left
      // out unrefused (its address is not known yet) and a re-check plans it.
      if (
         unread.every((t) => {
            const reading = readings[upstreamTableKey(t)];
            return reading && "unread" in reading && reading.brokerRefused;
         })
      ) {
         omitted.set(sourceID, UPSTREAM_CHECK_INCOMPLETE);
         reportPlanDiagnostic(
            "warn",
            "upstream_check_incomplete",
            "A source is not planned yet: this server had no free database session to read a table it reads from its warehouse's catalog; it is planned once a re-check reads it",
            {
               sourceID,
               tables: unread.map((t) => ({
                  connectionName: t.connectionName,
                  table: t.table,
               })),
            },
         );
         continue;
      }
      reportPlanDiagnostic(
         "warn",
         "upstream_unread",
         "A source is refused: a table it reads could not be read from its warehouse's catalog",
         {
            sourceID,
            tables: unread.map((t) => ({
               connectionName: t.connectionName,
               table: t.table,
            })),
         },
      );
      const tables = unread
         .map((t) => `"${t.table}" on connection "${t.connectionName}"`)
         .join(", ");
      // What the catalog read said, each table's, in full.
      const errors = unread.flatMap((t) => {
         const reading = readings[upstreamTableKey(t)];
         return reading && "unread" in reading && reading.detail
            ? [`"${t.table}": ${redactSecrets(reading.detail)}`]
            : [];
      });
      const overExtract = unreadOverExtract(unread);
      // A source over an extract's reader is answered from its author's
      // model, which reads the extract's own table and never its origin, so
      // "live" would mislead: it says what answers it instead.
      findings.push(
         overExtract
            ? notBuiltFinding(
                 compiled,
                 sourceID,
                 "upstream_unread",
                 `its build reads ${tables}, an extract's address, which no ` +
                    "build writes (a reader reads the extract's bound " +
                    "generation), so its table is never built: read it " +
                    "without storing it, or store over the extract query's " +
                    "own source",
                 ANSWERED_FROM_EXTRACT,
              )
            : notBuiltFinding(
                 compiled,
                 sourceID,
                 "upstream_unread",
                 `the columns of ${tables}, which its build reads, could not ` +
                    "be read from the warehouse's catalog" +
                    (errors.length > 0 ? ` (${errors.join("; ")})` : "") +
                    ", so its table's address is not known; it is planned " +
                    "once a reload, or a plan refresh, reads them",
              ),
      );
   }
   return { findings, dropped, omitted };
}

/**
 * The compiled plan less every table with no text address, each refused
 * alone as `address_unresolved`, naming why: its build is keyed by the
 * address, so it is never built, bound or served under a guessed one, and is
 * answered live (or refused, when it is never live). A failed upstream read
 * is refused before, as `upstream_unread`, and so is any refusal that names
 * what to change.
 */
function untextable(
   compiled: Omit<FinishedBuildPlan, "connections">,
): Refusals {
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
   for (const [sourceID, address] of Object.entries(compiled.addresses)) {
      if (typeof address === "string" || address.code !== UNTEXTABLE) {
         continue;
      }
      if (!compiled.tables[sourceID]) continue;
      dropped.add(sourceID);
      const why = compiled.textAddresses?.[sourceID];
      findings.push(
         notBuiltFinding(
            compiled,
            sourceID,
            "address_unresolved",
            `its table has no content address: ${
               typeof why === "object"
                  ? why.untextable
                  : "no text address was computed for it"
            }`,
         ),
      );
   }
   return { findings, dropped };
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
function missingContainers(
   compiled: Omit<FinishedBuildPlan, "connections">,
   readings: TargetContainerReadings | undefined,
   /** See {@link notBuiltFinding}. */
   answered?: string,
): Refusals & { missingContainers: Record<string, TargetContainer> } {
   const missing: Record<string, TargetContainer> = {};
   if (!readings) return { ...NO_REFUSALS, missingContainers: missing };
   // A source whose table another source's also is keeps its collision,
   // which fails the load (an invalid annotation outranks an unbuildable
   // one): refusing it here would hide its partner's collision.
   const shared = sharedTables(compiled);
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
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
            answered,
         ),
      );
   }
   return { findings, dropped, missingContainers: missing };
}

/**
 * The compiled plan less every BigQuery build whose reads span two or more
 * dataset locations, each refused alone as `cross_connection_location` under
 * its mechanism's `*-not-built` warning naming the locations and advising an
 * extract of each side into one database. No one BigQuery query reads across
 * locations, so its build would fail at the warehouse. Publisher never moves
 * a source on its own: the author declares the extract. A dataset whose
 * location was not read (a failed read, not found, none named) refuses
 * nothing: an unknown location is not a mismatch. Nor does a source that
 * shares its table with another, whose collision is judged first.
 */
function spanningLocations(
   compiled: Omit<FinishedBuildPlan, "connections">,
   readings: TargetContainerReadings | undefined,
   /** See {@link notBuiltFinding}. */
   answered?: string,
): Refusals {
   if (!readings) return NO_REFUSALS;
   const shared = sharedTables(compiled);
   const findings: PackageAnnotationFinding[] = [];
   const dropped = new Set<string>();
   for (const [sourceID, { source }] of Object.entries(compiled.tables)) {
      if (shared.has(sourceID)) continue;
      const locations = readLocationsOf(
         readContainersOfSource(source),
         readings,
      );
      if (locations.length < 2) continue;
      dropped.add(sourceID);
      findings.push(
         notBuiltFinding(
            compiled,
            sourceID,
            "cross_connection_location",
            spanningLocationsReason(locations),
            answered,
         ),
      );
   }
   return { findings, dropped };
}

/** What a finding on a planned table names. */
interface NamedTable {
   source: Pick<PersistSource, "name" | "sourceID">;
   kind: TablePlan["kind"];
   modelPath?: string;
   materialize?: { sourceName: string };
   spelling?: "materialize";
}

/**
 * The `*-not-built` finding refusing the plan's source `sourceID` alone, as
 * `reason`, under its mechanism's code: a `#(materialize)` source's, a
 * persisted view's, a rollup's, or a `#@ persist` source's.
 */
export function notBuiltFinding(
   compiled: Pick<FinishedBuildPlan, "persistedViews" | "persistedQueries"> & {
      tables: Readonly<Record<string, NamedTable>>;
   },
   sourceID: string,
   reason: RefusedReason,
   why: string,
   /** What answers it, in place of "live" (`so it is answered live`). */
   answered?: string,
): PackageAnnotationFinding {
   const table = compiled.tables[sourceID];
   const source = table.source;
   const model = table.modelPath ?? "";
   const refused = refusalKey(sourceID, source.name, reason, "database");
   const spelling = table.kind === "view" ? table.spelling : undefined;
   if (table.materialize) {
      return refusalFinding(
         materializeRefusal(
            { sourceName: table.materialize.sourceName, sourceID },
            why,
            { refused: reason },
         ),
         model,
         answered,
      );
   }
   if (isPersistedQuerySourceID(sourceID)) {
      const query = compiled.persistedQueries?.[sourceID];
      return refusalFinding(
         {
            kind: "query",
            queryName: query?.queryName ?? queryNameOfBuildName(source.name),
            reason: why,
            outcome: { refused },
            ...((query?.spelling ?? spelling)
               ? { spelling: query?.spelling ?? spelling }
               : {}),
         },
         model,
         answered,
      );
   }
   const view = persistedViewOf(compiled, source);
   if (view) {
      // Keyed by the source the plan holds.
      return refusalFinding(
         {
            kind: "view",
            ...view,
            sourceID,
            reason: why,
            outcome: { refused },
         },
         model,
         answered,
      );
   }
   if (isPersistedViewSource(source)) {
      // A persisted view the plan holds no names for: its own code, named
      // by its build source.
      const codes = refusalCodesOf("view", spelling);
      return {
         route: codes.route,
         outcome: "unservable",
         code: codes.notBuilt,
         message: `The persisted view built as "${source.name}" is not built, ${answered ?? "so it is served live"}: ${why}.`,
         subject: source.name,
         model,
         refused,
      };
   }
   const rollup = table.kind === "rollup";
   return {
      route: "@",
      outcome: "unservable",
      code: refusalCodesOf(rollup ? "rollup" : "persist").notBuilt,
      message: rollup
         ? `Rollup "${source.name}" is not built, ${answered ?? "so its measures are answered live"}: ${why}.`
         : `#@ persist source "${source.name}" is not built, ${answered ?? "so it is answered live"}: ${why}.`,
      subject: source.name,
      model,
      refused,
   };
}

/**
 * Whether `source` is a persisted view's generated build source: a persisted
 * result's that is not a named query's (`<query>__query`).
 */
function isPersistedViewSource(
   source: Pick<PersistSource, "sourceID">,
): boolean {
   return (
      isPersistedResultSourceID(source.sourceID) &&
      !isPersistedQuerySourceID(source.sourceID)
   );
}

/**
 * A persisted view's author names, as the plan recorded them for its
 * generated build source ({@link CompiledBuildPlan.persistedViews}), never
 * split back out of that source's name: undefined for a source that is not
 * a persisted view's, or a view the plan holds no record of.
 */
function persistedViewOf(
   compiled: Pick<CompiledBuildPlan, "persistedViews">,
   source: Pick<PersistSource, "sourceID">,
): { sourceName: string; viewName: string } | undefined {
   if (!isPersistedViewSource(source)) return undefined;
   return compiled.persistedViews?.[source.sourceID];
}

/**
 * The plan with each refusal record's `origin`, the mechanism that declared
 * it, read off the plan and never off a name: a persisted view's or query's
 * generated build source, the planned table's kind, and, for a declaration refused before it was
 * planned, the mechanism its `*-not-built` warning names.
 */
function withRefusalOrigins(
   plan: BuildPlan | null,
   tables: Readonly<Record<string, Pick<TablePlan, "kind">>>,
   notices: RefusalNotices,
): BuildPlan | null {
   const refused = plan?.refusedSources;
   if (!plan || !refused || Object.keys(refused).length === 0) return plan;
   const originOf = (sourceID: string): TableOrigin => {
      if (isPersistedResultSourceID(sourceID)) {
         return originOfTable("view", sourceID);
      }
      const table = tables[sourceID];
      if (table) return originOfTable(table.kind, sourceID);
      const declared = notices[sourceID]?.origin;
      if (declared) return declared;
      return (
         originOfNotBuiltCode(notices[sourceID]?.code ?? "") ?? "materialize"
      );
   };
   return {
      ...plan,
      refusedSources: Object.fromEntries(
         Object.entries(refused).map(([sourceID, r]) => [
            sourceID,
            { ...r, origin: originOf(sourceID) },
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
 * `build` less each edge from a plan to a joined side it only carries
 * (`carried`): its build copy re-roots the side for the builds that read
 * its table, so Malloy's target names it, but its own build reads none of
 * it, so it is no input of that build.
 */
function withoutCarriedEdges(
   build: SourceBuild,
   plans: readonly MaterializePlan[],
): SourceBuild {
   const carried = new Map(
      plans.flatMap((p) => {
         const ids = (p.joinedStored ?? []).flatMap((j) =>
            j.carried ? [j.sourceID] : [],
         );
         return ids.length > 0 ? [[p.sourceID, new Set(ids)] as const] : [];
      }),
   );
   if (carried.size === 0) return build;
   return {
      ...build,
      dependsOn: Object.fromEntries(
         Object.entries(build.dependsOn).map(([id, reads]) => {
            const drop = carried.get(id);
            return [id, drop ? reads.filter((r) => !drop.has(r)) : reads];
         }),
      ),
   };
}
