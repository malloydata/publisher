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

import type { FileLeftOut } from "../domain/build_file";
import { BuildCancelledError } from "../domain/build_cancelled";
import type { PackagePlan } from "../domain/package_plan";
import type { PlanDiagnostic } from "../domain/plan_diagnostic";
import { MODEL_FILE_SUFFIX } from "../../../constants";
import type { PackageAnnotationFinding } from "../../core/annotations/annotation_reader";
import {
   collectModelBuildPlan,
   compilerKeysOf,
   modelPlanArgs,
   pairParentUnusable,
   planConnections,
   tablePlanDataOf,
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
import type { CompiledBuildPlan } from "../domain/compiled_build_plan";
import { RunNotPlannedError } from "../domain/run_not_planned";
import type { TablePlan } from "../domain/table_plans";
import { canonicalJson } from "../../address/digest";
import {
   compilerBuildId,
   isUnkeyable,
   type PlanAddresses,
   unkeyableReason,
} from "./addressing";
import { type BuildModels, tablesToBuild } from "./build_models";
import { planAtSettings, type Settings } from "./plan_at_settings";
import type { StoredTables } from "./stored_tables";
import { loadGateText } from "./load_gate_text";
import { newCrossFileCompanions } from "./materialize_compile";
import {
   addKeyCheckInputs,
   compileRunKeyChecks,
   emptyKeyCheckInputs,
   type KeyCheckInputs,
} from "./run_key_checks";
import { createEventLoopYielder } from "../../core/event_loop_yield";
import { packageFiles } from "../text/package_files";
import { compileURL } from "../../core/compile_root";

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
            ...refusedFileOmissions(compileURL(modelPath).href),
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
   // A run leaves the check to the build, which stops before it writes.
   const containers =
      use === "run" ? undefined : pkg.readTargetContainers?.bind(pkg);
   return {
      ...(read ? { readUpstreamSchemas: (tables) => read(tables, use) } : {}),
      ...(containers ? { readTargetContainers: containers } : {}),
      warnOfTargets: pkg.getVersionId() !== undefined,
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

/** What a run is planned from in place of a compile. */
export interface BuildPlanInputs {
   /** The version file's. */
   stored: StoredTables;
   /** Of this moment. Which connections have one digest is read from the connections. */
   settings: Omit<Settings, "digestShared">;
   /** The load worker's, made for this run. */
   built: BuildModels;
   /** Absent: none. */
   leftOut?: readonly FileLeftOut[];
}

/**
 * The plan that {@link compilePackageBuildPlan} makes, with no compile: what the
 * version's file knows under `settings`, and the sources in the build models. Throws
 * when a planned table has none, and when one's address is made of something else in
 * the models than in the facts: it would then name the rows of another build.
 */
export async function planToBuild(
   pkg: Pick<BuildPlanPackage, "getMalloyConnection" | "boundTableContract">,
   { stored, settings, built }: BuildPlanInputs,
   signal?: AbortSignal,
): Promise<{
   packagePlan: PackagePlan<PackageAnnotationFinding>;
   compiled: Pick<
      CompiledBuildPlan,
      "tables" | "connections" | "addressReads" | "keyCheckCompilers"
   >;
}> {
   const { connections, connectionDigests } = await planConnections(
      pkg,
      stored.connections.map((connectionName) => ({ connectionName })),
   );
   const digests = Object.values(connectionDigests);
   const now: Settings = {
      ...settings,
      digestShared: {
         shared: (name) => {
            const digest = connectionDigests[name];
            const peers = digests.filter((one) => one === digest);
            return peers.length > 1 ? digest : undefined;
         },
      },
   };
   let planned = planAtSettings(stored, now);
   for (const [sourceID, { name }] of Object.entries(planned.tables)) {
      if (isSameBuild(stored.tables[sourceID], built.tables[sourceID]))
         continue;
      throw new RunNotPlannedError(
         `The files of the package changed while its run was planned: ${name} is not what was planned.`,
         { isForNow: true },
      );
   }
   const { tables, keyCheckCompilers } = await tablesToBuild(
      planned.tables,
      built,
      { lookupConnection: (name) => pkg.getMalloyConnection(name ?? "") },
      signal,
   );
   const unkeyable = new Map(
      Object.entries(tables).flatMap(([sourceID, { source }]) => {
         const why = unkeyableReason(source);
         return why === undefined ? [] : [[sourceID, why] as const];
      }),
   );
   // Only the models tell it, and what has no address is planned otherwise.
   if (unkeyable.size > 0) {
      planned = planAtSettings(stored, { ...now, unkeyable });
   }
   for (const table of Object.values(tables)) {
      // Of the parent's table that is bound now, which no file knows.
      const unusableUpstream =
         table.materialize &&
         pairParentUnusable(table.materialize, (sourceID) =>
            pkg.boundTableContract?.(sourceID),
         );
      if (unusableUpstream) {
         Object.assign(table, {
            unusableUpstream,
            unusableUnlessParentRebuilt: true,
         });
      }
   }
   const packagePlan: PackagePlan<PackageAnnotationFinding> = {
      ...planned,
      addresses: withCompilerKeys(planned.addresses, tables),
      connectionDigests,
      tables: tablePlanDataOf(tables),
   };
   packagePlan.compilerKeys = compilerKeysOf({ ...packagePlan, tables });
   const { addressReads } = built;
   return {
      packagePlan,
      compiled: { tables, connections, addressReads, keyCheckCompilers },
   };
}

/**
 * Whether the address of `planned` is that of the rows `built` gives. The keys of the
 * two compiles do not say it: they hold the name of every connection there is. Left
 * out are the package's data files, which a build reads as they are then.
 */
function isSameBuild(
   planned: StoredTables["tables"][string] | undefined,
   built: BuildModels["tables"][string] | undefined,
): boolean {
   const [one, other] = [planned, built].map((table) => {
      if (!table) return undefined;
      const { address } = table;
      if ("untextable" in address) return canonicalJson(address);
      const { packageFiles: _, versionId: __, ...madeOf } = address;
      return canonicalJson(madeOf);
   });
   return one !== undefined && one === other;
}

/**
 * `addresses`, with the key by which Malloy looks up the table of each source that
 * lost its address to one on another connection. The settings know only that two
 * sources have one such key, and a build must read no table at it.
 */
function withCompilerKeys(
   addresses: PlanAddresses,
   tables: Readonly<Record<string, TablePlan>>,
): PlanAddresses {
   return Object.fromEntries(
      Object.entries(addresses).map(([sourceID, one]) => {
         if (typeof one === "string" || !one.withheld) return [sourceID, one];
         const [address] = one.withheld;
         const { source, target } = tables[sourceID]!;
         const key = isUnkeyable(source)
            ? undefined
            : compilerBuildId(source, target);
         const withheld = [address!, ...(key && key !== address ? [key] : [])];
         return [sourceID, { ...one, withheld }];
      }),
   );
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
