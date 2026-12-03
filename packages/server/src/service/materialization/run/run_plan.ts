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
import type { KeyCheckCompiler } from "../domain/key_check";
import type { PackagePlan } from "../domain/package_plan";
import type { TablePlan } from "../domain/table_plans";
import type { PlanDiagnostic } from "../domain/plan_diagnostic";
import {
   compilePackageBuildPlan,
   runLoadGateText,
} from "../plan/build_plan_compile";
import {
   collectPlanDiagnostics,
   derivePackagePlan,
   observeUnscopedPlanDiagnostics,
   projectToStoredColumns as projectToStoredColumnsOf,
} from "../plan/build_plan";
import { MaterializationEligibilityError } from "../../../errors";
import {
   recordEligibilityRefusals,
   recordEligibilityRefused,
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
      >
   > & {
      /** sourceID -> the table planned for it, with its compiled source. */
      tables: Record<string, TablePlan>;
      connections: Map<string, MalloyConnection>;
      /** Each `#(materialize)` uniqueness check's compiler, by its key. */
      keyCheckCompilers?: ReadonlyMap<string, KeyCheckCompiler>;
   };

/** What a run compiles its plan from: the package as loaded. */
type RunPlanPackage = Parameters<typeof compilePackageBuildPlan>[0];

/** A run's plan, and the package plan the load gate reads beside it. */
interface CompiledRunPlan {
   runPlan: RunPlan;
   packagePlan: ReturnType<typeof derivePackagePlan>;
}

/**
 * Compile `pkg`'s plan for a run on this thread: the package's files
 * compiled once, its {@link PackagePlan} derived from that compile as a load
 * derives it, and the run's view taken from both. The derivation's findings
 * are logged once it returns or throws, under `packageName`.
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
   return {
      runPlan: {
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
         tables: compiled.tables,
         connections: compiled.connections,
         ...(compiled.keyCheckCompilers
            ? { keyCheckCompilers: compiled.keyCheckCompilers }
            : {}),
      },
      packagePlan,
   };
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

/**
 * A source's build SQL projected to the columns its stored table holds
 * (plan's `projectToStoredColumns`), its `public_surface_unknown` refusal
 * counted here, where a run builds, and never by a simulated build.
 */
export function projectToStoredColumns(
   ...args: Parameters<typeof projectToStoredColumnsOf>
): string {
   try {
      return projectToStoredColumnsOf(...args);
   } catch (err) {
      if (err instanceof MaterializationEligibilityError) {
         recordEligibilityRefused("public_surface_unknown");
      }
      throw err;
   }
}

// The plan's per-source derivations the run reads: addresses, build SQL,
// annotation fields, stored columns, and the gates a source is held to.
export {
   buildSQLOf,
   plannedAddressOf,
   type PlanAddresses,
   upstreamSchemasOfSource,
   withheldKeysOf,
   withoutWithheldKeys,
} from "../plan/addressing";
export {
   addressSQL,
   buildReadsTable,
   collectIncrementalDeclarations,
   compiledSourceIDOf,
   compilerBuildId,
   deriveAnnotationFields,
   deriveColumns,
   foldDistinctTableNames,
   planAddresses,
   plannedSources,
   resolveQueryMetadata,
   sharedTables,
   storedColumnNames,
   storedColumnOf,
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
export { extensionOverStoredModel } from "../plan/materialize_stored_chain";
export { declaredStorage } from "../plan/persist_source_fields";
