// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Compiling a package's build plan on the main thread, against the package's
 * live connections: the build path (MaterializationService), and a load whose
 * plan the package-load worker left at its soft deadline. It compiles each
 * model through `GeneratedFiles` over the package's files on disk, where the
 * worker compiles from its own file map; both finish through the one tail
 * (`finishPackagePlan`, `derivePackagePlan`).
 *
 * Only a run's plan compiles the key checks its builds run
 * ({@link compileRunKeyChecks}); no load reads them.
 */

import { BuildCancelledError } from "../domain/build_cancelled";
import type { KeyCheckCompiler } from "../domain/key_check";
import type { PackagePlan } from "../domain/package_plan";
import type { PlanDiagnostic } from "../domain/plan_diagnostic";
import { modelDefOf, primaryKeyOf } from "../../model/ir/compiled_model";
import { MODEL_FILE_SUFFIX } from "../../../constants";
import type { PackageAnnotationFinding } from "../../core/annotations/annotation_reader";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   collectModelBuildPlan,
   modelPlanArgs,
   derivePackagePlan,
   emptyBuildPlanParts,
   finishPackagePlan,
   refusedFileOmissions,
   type BuildPlanParts,
   type FinishedBuildPlan,
   type TargetContainerPlanReader,
   type UpstreamSchemaReader,
} from "./build_plan";
import {
   collectPlanDiagnostics,
   reportPlanFailedOnModel,
} from "./plan_diagnostics";
import {
   type BuildPlanPackage,
   modelsOfTables,
   type StoredAddressPort,
} from "../domain/plan_input";
import { loadGateText } from "./load_gate_text";
import { newCrossFileCompanions } from "./materialize_compile";
import {
   joinOneKey,
   joinOneKeysOf,
   joinedKeyNeedsOf,
   parentKeyNeedsOf,
   type JoinedKeyNeed,
   type ParentKeyNeed,
} from "./rollup_plan";
import type { RollupVariantPlan } from "../domain/table_plans";
import {
   compileGrainJoinKeyChecks,
   compileParentKeyChecks,
   parentKeyCheckCompiler,
   type GrainJoinKeySource,
} from "./rollup_compile";
import { reachableSourceIDs, SourceMap } from "../text/source_map";
import type { SourceJoin } from "../../model/ir/source_graph";
import { createEventLoopYielder } from "../../core/event_loop_yield";
import { packageFiles } from "../text/package_files";
import type { ModelMaterializer } from "@malloydata/malloy";

/**
 * What a run's key checks read of the package, gathered model by model as its
 * plan is collected ({@link compileRunKeyChecks}).
 */
interface KeyCheckInputs {
   joinOneKeys: Set<string>;
   /** Every source keyed on its primary key by a join, with its model's compiler. */
   parentKeyNeeds: {
      need: ParentKeyNeed;
      compile: (text: string) => Promise<string>;
   }[];
   /** Every source a join reaches on a column other than its primary key. */
   joinedKeyNeeds: {
      need: JoinedKeyNeed;
      compile: (text: string) => Promise<string>;
   }[];
   primaryKeys: Map<string, string>;
   /** Every declaration's joins, by sourceID, as the first model declaring it has them. */
   joins: Map<string, SourceJoin[]>;
   /** Every named source, with its first naming model's compiler: what a grain join key check reads. */
   namedSources: Map<string, GrainJoinKeySource>;
   /** Each `#(materialize)` uniqueness check's compiler over a run's manifest. */
   keyCheckCompilers: Map<string, KeyCheckCompiler>;
}

function emptyKeyCheckInputs(): KeyCheckInputs {
   return {
      joinOneKeys: new Set(),
      parentKeyNeeds: [],
      joinedKeyNeeds: [],
      primaryKeys: new Map(),
      joins: new Map(),
      namedSources: new Map(),
      keyCheckCompilers: new Map(),
   };
}

function addKeyCheckInputs(
   into: KeyCheckInputs,
   malloyModel: Parameters<typeof modelDefOf>[0],
   materializer: ModelMaterializer,
): void {
   const modelDef = modelDefOf(malloyModel);
   const map = SourceMap.of(modelDef);
   const compile = parentKeyCheckCompiler(materializer);
   for (const key of joinOneKeysOf(map)) into.joinOneKeys.add(key);
   for (const node of map.nodes()) {
      const key = primaryKeyOf(node.def);
      if (key !== undefined && !into.primaryKeys.has(node.sourceID)) {
         into.primaryKeys.set(node.sourceID, key);
      }
      if (!into.joins.has(node.sourceID)) {
         into.joins.set(node.sourceID, map.joinsOf(node.sourceID));
      }
      if (node.name !== undefined && !into.namedSources.has(node.sourceID)) {
         const connection = (node.def as { connection?: unknown }).connection;
         into.namedSources.set(node.sourceID, {
            name: node.name,
            connectionName:
               typeof connection === "string" ? connection : undefined,
            reads: () => reachableSourceIDs([node.def], modelDef),
            declaration: node.def,
            compile,
         });
      }
   }
   for (const need of parentKeyNeedsOf(map)) {
      into.parentKeyNeeds.push({
         need,
         compile,
      });
   }
   for (const need of joinedKeyNeedsOf(map)) {
      into.joinedKeyNeeds.push({
         need,
         compile,
      });
   }
}

/**
 * The key checks a run's builds run, set on the collected `parts`: a rollup
 * key check no join_one of the package reads is dropped (it would scan the
 * base for nothing), a query source read through a join_many keyed on its
 * primary key, a rollup's base reached by a join on another column, and the
 * key of each join_one a rollup's grain reads, are checked by the rollup's
 * build. Compiles queries, so only a run's plan pays for it: no load reads
 * any of it.
 */
async function compileRunKeyChecks(
   parts: BuildPlanParts,
   inputs: KeyCheckInputs,
): Promise<void> {
   const rollupPlans = Object.values(parts.tables).flatMap((table) =>
      table.rollup ? [table.rollup as RollupVariantPlan] : [],
   );
   for (const rollup of rollupPlans) {
      if (
         rollup.keyCheck &&
         !inputs.joinOneKeys.has(
            joinOneKey(rollup.baseSourceID, rollup.keyCheck.keyColumn),
         )
      ) {
         delete rollup.keyCheck;
      }
   }
   await compileParentKeyChecks(
      rollupPlans,
      inputs.parentKeyNeeds,
      inputs.joinedKeyNeeds,
   );
   await compileGrainJoinKeyChecks(
      rollupPlans,
      (sourceID) => inputs.joins.get(sourceID) ?? [],
      (sourceID) => inputs.namedSources.get(sourceID),
      new Set(
         Object.keys(parts.tables).filter(
            (sourceID) => !parts.tables[sourceID].rollup,
         ),
      ),
   );
}

/**
 * Collect every `.malloy` model's plan parts on this thread, in model order;
 * with `keyChecks`, also what a run's key checks read. A file the package
 * refused is never served, nor is any that imports it, so it is left out
 * without being compiled. Any other file that does not compile or cannot be
 * planned fails the whole plan, naming it: it is still served, and what the
 * rest of the plan depends on in it is not known.
 */
async function collectPackageParts(
   pkg: BuildPlanPackage,
   signal: AbortSignal | undefined,
   keyChecks: KeyCheckInputs | undefined,
): Promise<BuildPlanParts> {
   const parts = emptyBuildPlanParts();
   const yielder = createEventLoopYielder();
   // One compile of each cross-file parent's file for the whole plan.
   const crossFileCompanions = newCrossFileCompanions();
   const refused = pkg.refusedModelPaths?.();
   for (const modelPath of pkg.getModelPaths()) {
      // Only `.malloy` models declare persist sources. A `.malloynb` notebook
      // parses as a flat model and throws on its `>>>` cell delimiter, which
      // would abort the whole plan.
      if (!modelPath.endsWith(MODEL_FILE_SUFFIX)) continue;
      if (refused?.has(modelPath)) {
         parts.omittedSources.push(
            ...refusedFileOmissions(
               pathToFileURL(path.resolve(pkg.getPackagePath(), modelPath))
                  .href,
            ),
         );
         continue;
      }
      // Each compile below is a long synchronous stretch; give the event loop
      // a turn between models so requests are not held for the whole plan.
      // Checked after the yield, so a cancel that lands during it is seen.
      await yielder.maybeYield();
      if (signal?.aborted) throw new BuildCancelledError();

      const authorFiles = packageFiles(
         pkg.getPackagePath(),
         modelPath,
         pkg.getCompileConfig?.() ?? pkg.getMalloyConfig(),
      );
      try {
         // The gate classification needs the SAME live materializer that
         // compiled this model (see `classifyPersistSourceGate`).
         const { runtime, materializer } = await authorFiles.loadModel();
         const malloyModel = await materializer.getModel();
         if (keyChecks) addKeyCheckInputs(keyChecks, malloyModel, materializer);
         await collectModelBuildPlan(
            parts,
            modelPlanArgs(
               {
                  modelPath,
                  packagePath: pkg.getPackagePath(),
                  materializer,
                  malloyModel,
                  runtime,
                  getRuntime: (overlay, written) =>
                     authorFiles.runtime(overlay, written),
               },
               pkg,
               {
                  crossFileCompanions,
                  keyCheckCompilers: keyChecks?.keyCheckCompilers,
               },
            ),
         );
      } catch (error) {
         if (!(error instanceof BuildCancelledError)) {
            reportPlanFailedOnModel(modelPath);
         }
         throw error;
      }
   }
   return parts;
}

function upstreamReaderOf(
   pkg: BuildPlanPackage,
   use: "load" | "run",
): {
   readUpstreamSchemas?: UpstreamSchemaReader;
   readTargetContainers?: TargetContainerPlanReader;
   warnOfTargets: boolean;
} {
   const read = pkg.readUpstreamSchemas?.bind(pkg);
   const versioned = pkg.getVersionId() !== undefined;
   // A version's run leaves the check to the build, which stops before it
   // writes; its load only warns.
   const containers =
      versioned && use === "run"
         ? undefined
         : pkg.readTargetContainers?.bind(pkg);
   return {
      ...(read ? { readUpstreamSchemas: (tables) => read(tables, use) } : {}),
      ...(containers ? { readTargetContainers: containers } : {}),
      warnOfTargets: versioned,
   };
}

/**
 * A run's build plan, compiled on this thread against the package's live
 * connections, its key checks included. Its findings (`plan_diagnostics.ts`)
 * go to the caller's collection.
 */
export async function compilePackageBuildPlan(
   pkg: BuildPlanPackage,
   signal?: AbortSignal,
   {
      keepIncrementalUnbuildable = false,
   }: {
      /**
       * Keep a source whose valid incremental declaration this deployment
       * cannot honour (incremental_policy's rules 6, 7 and 12), rather than
       * refuse it alone. For a spec that plans incremental machinery on
       * DuckDB, which no load or run does.
       */
      keepIncrementalUnbuildable?: boolean;
   } = {},
): Promise<FinishedBuildPlan> {
   const keyChecks = emptyKeyCheckInputs();
   const parts = await collectPackageParts(pkg, signal, keyChecks);
   await compileRunKeyChecks(parts, keyChecks);
   // The build path reads this plan directly: a `#(materialize)` source
   // refused for its table name, or a source whose incremental declaration
   // this deployment cannot honour, must not build here either.
   return finishPackagePlan(parts, {
      getMalloyConnection: (name) => pkg.getMalloyConnection(name),
      versionScoped: versionOwnsTables(pkg),
      planProxiesAsHost: pkg.plansProxiesAsHost?.() === true,
      extractReaderStored: (await pkg.extractReaderStored?.()) ?? [],
      keyCheckCompilers: keyChecks.keyCheckCompilers,
      keepIncrementalUnbuildable,
      ...upstreamReaderOf(pkg, "run"),
      // Each table's text address, from the connections as built.
      ...(await storedAddressPortOf(pkg, parts)),
   });
}

/**
 * A load's package plan, derived on this thread when the load worker left it
 * at its soft deadline: the worker's plan, compiled from the files on disk,
 * with the findings its derivation reported. Logs and records nothing: the
 * caller logs the findings and records the plan's eligibility refusals, as
 * it does the worker's.
 */
export async function computeLoadPlan(
   pkg: BuildPlanPackage,
   signal?: AbortSignal,
   /**
    * Where its findings are gathered, which the caller can pass to keep what
    * a derivation that throws found before it threw.
    */
   diagnostics: PlanDiagnostic[] = [],
): Promise<{
   packagePlan: PackagePlan<PackageAnnotationFinding>;
   diagnostics: PlanDiagnostic[];
}> {
   const packagePlan = await collectPlanDiagnostics(diagnostics, async () => {
      const parts = await collectPackageParts(pkg, signal, undefined);
      const compiled = await finishPackagePlan(parts, {
         getMalloyConnection: (name) => pkg.getMalloyConnection(name),
         versionScoped: versionOwnsTables(pkg),
         planProxiesAsHost: pkg.plansProxiesAsHost?.() === true,
         extractReaderStored: (await pkg.extractReaderStored?.()) ?? [],
         ...upstreamReaderOf(pkg, "load"),
         // The load's plan addresses each table as the run that builds it.
         ...(await storedAddressPortOf(pkg, parts)),
      });
      return derivePackagePlan(compiled, pkg.getMaterializationConfig());
   });
   return { packagePlan, diagnostics };
}

/** {@link computeLoadPlan}'s package plan alone. */
export async function computePackageBuildPlan(
   pkg: BuildPlanPackage,
   signal?: AbortSignal,
): Promise<PackagePlan<PackageAnnotationFinding>> {
   return (await computeLoadPlan(pkg, signal)).packagePlan;
}

/**
 * The load gate's text over a package plan a run derived
 * (plan/load_gate_text.ts), so the run refuses what the load refuses: empty
 * when the files carry no invalid materialization annotation. The caller
 * records the plan's eligibility refusals, as every adopted plan's are.
 */
export function runLoadGateText(
   packagePlan: PackagePlan<PackageAnnotationFinding>,
   judgement: { versionScoped: boolean },
): string {
   return loadGateText(packagePlan, judgement);
}

/**
 * The package's answers for its tables' text addresses, when it gives them;
 * none when the plan stores nothing ({@link modelsOfTables}).
 */
async function storedAddressPortOf(
   pkg: BuildPlanPackage,
   parts: Pick<BuildPlanParts, "tables">,
): Promise<{ storedAddressPort?: StoredAddressPort }> {
   const models = modelsOfTables(parts.tables);
   const port = models && (await pkg.storedAddressPort?.(models));
   return port ? { storedAddressPort: port } : {};
}

/**
 * Whether the package's tables are named per version: a published version
 * of a `scope: "version"` package (the run's `ownedVersionOf`). An
 * unversioned package writes an author's `name=` as given whatever its scope.
 */
function versionOwnsTables(pkg: BuildPlanPackage): boolean {
   return (
      pkg.getPackageMetadata().scope === "version" &&
      pkg.getVersionId() !== undefined
   );
}
