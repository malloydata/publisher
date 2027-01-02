// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The run's compiled view of a package's plan ({@link RunPlan}), and the one
 * door from `run/` into `plan/`: the run compiles its plan here
 * ({@link compileRunPlan}) and reads every per-source derivation the plan
 * owns through the names below, so the run depends on the planner in one
 * module and nowhere else.
 *
 * A run compiles the package's files on the thread that builds, because a
 * build needs what no plain-data plan carries: each table's live
 * `PersistSource`, the connections, and the key-check compilers. Everything
 * else it reads (build order, digests, folds, addresses) is the
 * {@link PackagePlan} the load derives from the same compile, and the run's
 * load gate reads that plan, so the run and the load judge one record.
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import type { CompiledBuildPlan } from "../domain/compiled_build_plan";
import type { KeyCheckCompiler } from "../domain/key_check";
import type { PackagePlan } from "../domain/package_plan";
import type { TablePlan } from "../domain/table_plans";
import type { PlanDiagnostic } from "../domain/plan_diagnostic";
import {
   type BuildPlanInputs,
   compilePackageBuildPlan,
   planToBuild,
   runLoadGateText,
} from "../plan/build_plan_compile";
import {
   collectPlanDiagnostics,
   derivePackagePlan,
   observeUnscopedPlanDiagnostics,
} from "../plan/build_plan";
import { type RunFiles, runFilesOf } from "./left_out";
import {
   recordEligibilityRefusals,
   recordOmissions,
   reportPlanDiagnostics,
} from "./run_telemetry";

// A finding a per-source reader reports while a run reads it directly (no
// derivation collecting it) is logged at once, under the run's package.
observeUnscopedPlanDiagnostics((diagnostic) =>
   reportPlanDiagnostics([diagnostic]),
);

/**
 * The run's compiled view of a package's plan: the {@link PackagePlan}'s
 * build data, each planned table with its live source, and the connections
 * and key-check compilers a build runs with.
 */
export type RunPlan = Pick<PackagePlan, "builds" | "connectionDigests"> &
   Partial<
      Pick<
         PackagePlan,
         | "connectionTypes"
         | "proxiedConnections"
         | "managedConnections"
         | "versionScoped"
         | "tableFolds"
         | "upstreamSchemas"
         | "addresses"
         | "asOfBuild"
         | "accessReads"
      > &
         Pick<CompiledBuildPlan, "addressReads">
   > & {
      /** sourceID -> the table planned for it, with its compiled source. */
      tables: Record<string, TablePlan>;
      connections: Map<string, MalloyConnection>;
      /** Each `#(materialize)` uniqueness check's compiler, by its key. */
      keyCheckCompilers?: ReadonlyMap<string, KeyCheckCompiler>;
   };

/** What a run compiles its plan from: the package as loaded. */
type RunPlanPackage = Parameters<typeof compilePackageBuildPlan>[0];

/** The package as a run plans it. `Package` gives it for each version that is held. */
export interface PackageToRun extends RunPlanPackage {
   /**
    * What a run is planned from, made for that run. It rejects where the load worker
    * cannot make its part: the run then fails. `asLoaded`: of the files that the package
    * answers from, also where it has no version. Absent: the run compiles its plan.
    */
   runInputs?(
      signal?: AbortSignal,
      of?: { asLoaded?: boolean },
   ): Promise<BuildPlanInputs>;
}

/** A run's plan, and the package plan the load gate reads beside it. */
interface CompiledRunPlan {
   runPlan: RunPlan;
   packagePlan: ReturnType<typeof derivePackagePlan>;
   /** Absent where this thread compiled the plan. */
   files?: RunFiles;
}

/** What a run builds of `pkg`, or, with `asLoaded`, a simulated build. */
export async function planForRun(
   pkg: PackageToRun,
   signal?: AbortSignal,
   packageName?: string,
   of?: { asLoaded?: boolean },
): Promise<CompiledRunPlan> {
   return pkg.runInputs
      ? runPlanOf(pkg, await pkg.runInputs(signal, of), signal, packageName)
      : compileRunPlan(pkg, signal, packageName);
}

/**
 * Compile `pkg`'s plan on this thread: the package's files
 * compiled once, its {@link PackagePlan} derived from that compile as a load
 * derives it, and the run's view taken from both. The derivation's findings
 * are logged once it returns or throws, under `packageName`. Only a spec's package has
 * no {@link PackageToRun.runInputs}, so only a spec comes here.
 */
export async function compileRunPlan(
   pkg: RunPlanPackage,
   signal?: AbortSignal,
   packageName?: string,
): Promise<CompiledRunPlan> {
   const diagnostics: PlanDiagnostic[] = [];
   let compiled: Awaited<ReturnType<typeof compilePackageBuildPlan>>;
   let packagePlan: ReturnType<typeof derivePackagePlan>;
   try {
      compiled = await collectPlanDiagnostics(diagnostics, () =>
         compilePackageBuildPlan(pkg, signal),
      );
      packagePlan = collectPlanDiagnostics(diagnostics, () =>
         derivePackagePlan(compiled, pkg.getMaterializationConfig()),
      );
   } finally {
      reportPlanDiagnostics(diagnostics, packageName);
   }
   return { runPlan: runPlanIn(packagePlan, compiled), packagePlan };
}

/** The run's view of `packagePlan`, with what of `compiled` no plain data holds. */
function runPlanIn(
   packagePlan: PackagePlan<unknown>,
   compiled: Pick<
      CompiledBuildPlan,
      "tables" | "connections" | "addressReads" | "keyCheckCompilers"
   >,
): RunPlan {
   const { addressReads, keyCheckCompilers } = compiled;
   return {
      builds: packagePlan.builds,
      connectionDigests: packagePlan.connectionDigests,
      connectionTypes: packagePlan.connectionTypes,
      ...(packagePlan.proxiedConnections
         ? { proxiedConnections: packagePlan.proxiedConnections }
         : {}),
      managedConnections: packagePlan.managedConnections,
      versionScoped: packagePlan.versionScoped,
      tableFolds: packagePlan.tableFolds,
      upstreamSchemas: packagePlan.upstreamSchemas,
      addresses: packagePlan.addresses,
      asOfBuild: packagePlan.asOfBuild,
      accessReads: packagePlan.accessReads,
      ...(addressReads ? { addressReads } : {}),
      tables: compiled.tables,
      connections: compiled.connections,
      ...(keyCheckCompilers?.size ? { keyCheckCompilers } : {}),
   };
}

/**
 * A run's plan of `from`: the version's file, the settings of the moment and the build
 * models that the load worker made. Nothing compiles on this thread. Its findings are
 * logged as a compiled one's are.
 */
export async function runPlanOf(
   pkg: Parameters<typeof planToBuild>[0],
   from: BuildPlanInputs,
   signal?: AbortSignal,
   packageName?: string,
): Promise<CompiledRunPlan> {
   const diagnostics: PlanDiagnostic[] = [];
   try {
      const { packagePlan, compiled } = await collectPlanDiagnostics(
         diagnostics,
         () => planToBuild(pkg, from, signal),
      );
      return {
         runPlan: runPlanIn(packagePlan, compiled),
         packagePlan,
         files: runFilesOf(from),
      };
   } finally {
      reportPlanDiagnostics(diagnostics, packageName);
   }
}

/**
 * The load gate's own text over a run's package plan, so the run refuses
 * what the package's load refuses; empty when it refuses nothing. The plan's
 * eligibility refusals and omissions are recorded, as every adopted plan's
 * are.
 */
export function runPlanGateText(
   packagePlan: CompiledRunPlan["packagePlan"],
   judgement: { versionScoped: boolean },
): string {
   recordEligibilityRefusals(packagePlan.eligibilityRefused);
   recordOmissions(packagePlan.plan);
   return runLoadGateText(packagePlan, judgement);
}

// The plan's per-source derivations the run reads: addresses, build SQL,
// annotation fields, stored columns, and the gates a source is held to.
export {
   addressSQL,
   buildSQLOf,
   compiledSourceIDOf,
   compilerBuildId,
   foldDistinctTableNames,
   planAddresses,
   plannedAddressOf,
   type PlanAddresses,
   upstreamSchemasOfSource,
   withheldKeysOf,
} from "../plan/addressing";
export {
   collectIncrementalDeclarations,
   deriveAnnotationFields,
   deriveColumns,
   layerDeclaredQueryMetadata,
   resolveQueryMetadata,
   sharedTables,
   tierGateInputs,
} from "../plan/build_plan";
export { generatedNameOwner } from "../plan/build_file_generator";
export {
   assertKeyable,
   assertNoUnboundParameter,
   assertPlacementNamed,
   assertTierEligible,
   unkeyableRefusal,
} from "../plan/materialization_eligibility";
