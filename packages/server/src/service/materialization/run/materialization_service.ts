// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The run's front door ({@link MaterializationService}): creates, lists,
 * reads, stops and deletes materialization runs, and starts each build in the
 * background. Its {@link RunCollaborators} are the steps a run takes (the
 * build, a source's build, the commit), each
 * replaceable from the constructor. Called by the materialization controller,
 * main_server.ts, the scheduler and index.ts; main_server.ts reaches the
 * reclaimer through it.
 *
 * Effects: writes the run store; one active run per package, held by the
 * store's unique index; every table write goes through its collaborators.
 */

import { MalloyError } from "@malloydata/malloy";
import { FENCE_KEY, runFence, withRunFence } from "../domain/fence";
import {
   extractTargetOf,
   RunTargets,
   type PlannedTarget,
} from "./target_checkpoints";
import {
   RESUME_OF_KEY,
   resumedTargetsOf,
   RunResumer,
   type ResumeConfig,
   type ResumedTargets,
} from "./run_resume";
import { isGeneration } from "../domain/generation";
import { trackBackgroundWork } from "../../core/background_work";
import { errorCodeOf } from "../../../error_code";
import { BuildCancelledError } from "../domain/build_cancelled";
import { leafKey, type TableRecord } from "../domain/physical_table";
import { listsAnyTable } from "../domain/one_plan";
import { resultOfBuildName } from "../domain/table_name";
import {
   BadRequestError,
   BuildInstructionsInvalidError,
   BuildPlanUnavailableError,
   ExtractOriginChangedError,
   ConnectionFailedError,
   ConnectionNotFoundError,
   databaseAccessFailure,
   InvalidArgumentError,
   InvalidStateTransitionError,
   MaterializationConflictError,
   MaterializationNotFoundError,
   ModelCompilationError,
   PackageVersionError,
   UnconfiguredConnectionError,
   FenceStaleError,
} from "../../../errors";
import { TablePath, UnquotableIdentifierError } from "../../core/quoting";
import { isUsableTableName } from "./manifest_loader";
import { logger } from "../../../logger";
import { withCompileReason } from "../../../model_compiles";
import { redactLocation } from "../../../redaction";
import type { MaterializationMode } from "../../../materialization_metrics";
import {
   Materialization,
   type MaterializationTarget,
} from "../../../storage/DatabaseInterface";
import { DuplicateActiveMaterializationError } from "../../../storage/duckdb/MaterializationRepository";
import type { components } from "../../../api";
import { withSpan } from "../../../telemetry";
import {
   parseEnvironmentName,
   parsePackageName,
   VersionRef,
} from "../../core/identity";
import { resolveEnvironmentId } from "./resolve_environment";
import { refuseUnderSimulation, simulationActive } from "../../core/simulation";
import {
   TABLE_OWNERS_KEY,
   isVersionOwnedRun,
   ownedVersionOf,
   ServingReader,
   tableNamesIn,
   type WriteTarget,
   WRITES_TABLES_KEY,
} from "../domain/serving_line";
import type {
   ConnectionsAt,
   MaterializationEnvironment,
   MaterializationHost,
   MaterializationPackage,
   RunStore,
} from "../host";
import { planForRun, type RunPlan, runPlanGateText } from "./run_plan";
import {
   declaringFile,
   keptForLeftOut,
   NO_FILES,
   nothingBuiltWithout,
   type RunFiles,
   type TableOwners,
   tableOwnersIn,
   tableOwnersOf,
   toldOf,
} from "./left_out";
import { type OmittedInRun, omittedInRun } from "./omitted_in_run";
import {
   type InputRefusals,
   inputRefusalsOf,
   keptWhereRefused,
   refusedStoredUpstream,
} from "./input_refusals";
import {
   BuildInstruction,
   BuildPlan,
   LedgerEntry,
   MalformedLedgerEntry,
   ManifestEntry,
   ManifestReference,
   MergeKeyNotUnique,
   RefusedSource,
   SourceFailure,
} from "../domain/types";
import {
   BuildRunFailedError,
   combineRetryable,
   failedRunManifestOf,
   withFailedRunManifest,
} from "./build_failure_class";
import { autoExtractOrders } from "./extract_auto_orders";
import {
   extractBuilder,
   type ExtractNode,
   type StoredRead,
} from "./extract_build";
import type { MechanismBuilder } from "./run_walk";
import type {
   InstructedBuildOptions,
   StoredSoFar,
} from "./materialization_instructed_run";
import {
   ExtractBuildRefusedError,
   ExtractCallerDependentError,
} from "./extract_build_errors";
import { EXTRACT_GATE_REFUSAL } from "../domain/gate_refusal";
import type {
   ExtractBuildOrder,
   PlannedExtract,
} from "../domain/extract_generation";
import { checkExtractInstructions } from "../domain/extract_instructions";
import { MAIN_ONLY, managedSchemasOf } from "../../connections/connection_type";
import {
   indexBoundLedger,
   incrementalRunContext,
   type IncrementalRunContext,
} from "./incremental_build";
import { boundParentReads, incrementalEntriesOf } from "./incremental_upstream";
import { typesOfEntry } from "./live_upstream_types";
import {
   INLINE_UNIQUENESS_KEY,
   uncontestedAutoRun,
   UniquenessLedger,
   uniquenessPassesIn,
   withoutUniquenessPasses,
} from "./inline_uniqueness";
import { InstructedBuild, tableSiteContext } from "./instructed_build";
import { mintPastStamps } from "./stamped_generations";
import {
   ManifestCommitter,
   rebindsOwnVersionAfter,
} from "./manifest_committer";
import {
   type EligibilityTier,
   planRefusalOf,
} from "./materialization_instructed_run";
import { interruptedByShutdown, isActiveRun, outcomeFor } from "./run_status";
import { packageRelativeRun, withPackageScope } from "./build_upstreams";
import { recordSweptRuns, tallySources } from "./run_telemetry";
import type { QueryContext } from "../../connections/query_metadata";
import { packageOwner } from "./table_mark_sql";
import { Reclaimer, RENAMED_TABLES_KEY } from "./reclaimer";
import { RunLifecycle } from "./run_lifecycle";
import {
   buildKindOf,
   buildKindsByAddress,
   reportSourceRefused,
   reportSourceReused,
   RunTelemetry,
   runTriggerOf,
   withRunTelemetry,
} from "./run_telemetry";
import {
   declaredFreshnessIndex,
   pastDeclaredWindow,
   stampDataAsOf,
} from "./freshness_stamp";
import {
   deriveSelfInstructions,
   type RenamedTable,
   refuseRetiredLedgerPlaces,
   type StaleLedgerEntry,
   validateInstructions,
   writeTargetsFor,
   placedInstructions,
} from "./run_instructions";
import { packageRelativeText } from "../../../package_relative_text";
import { buildSource } from "./source_build";
import { deriveHoldingCarried } from "./carried_hold";
import type { SkipReason } from "./skip_unchanged_inputs";
import { TableClaims } from "./table_claims";
import {
   hasAuthorTableName,
   uncarryLostTables,
   uncarryUnownedTables,
} from "./table_ownership";
import { selfAssignTableName } from "./build_table_names";
import { isRollupOrigin } from "../domain/table_plans";
import { readRunHistory } from "./run_history";
import { withSessionScope } from "../../sessions/scope";
import { buildSessionWaitUntil } from "./build_session_wait";
import { locks } from "../../locks";
import { inCompileFolder } from "../../core/compile_root";

/** What a run is asked to do: createMaterialization's options, resolved. */
export interface RunBuildOptions {
   sourceNames: string[] | undefined;
   forceRefresh: boolean;
   reseed: boolean;
   buildInstructions: BuildInstruction[] | undefined;
   ledger: LedgerEntry[] | undefined;
   /** The caller's ledger entries the controller dropped as malformed. */
   malformedLedger?: MalformedLedgerEntry[];
   referenceManifest: ManifestReference[] | undefined;
   trigger: "on_demand" | "scheduler";
   runContext?: components["schemas"]["RunContext"];
   /** The version createMaterialization resolved; null when unversioned. */
   version: string | null;
   /** The interrupted run this run resumes (run_resume.ts). */
   resumeOf?: string;
}

/**
 * The steps a run takes through the service's collaborators, each one
 * replaceable from the constructor. The real ones reach each other through
 * this set, so replacing one step (one source's build, a commit) changes it
 * wherever a run takes it.
 */
export interface RunCollaborators {
   /** The background run a create starts: the build, inside its telemetry. */
   runBuild(
      id: string,
      environmentName: string,
      packageName: string,
      opts: RunBuildOptions,
      signal: AbortSignal,
   ): Promise<void>;
   /** An auto-run's instructions (run_instructions.ts). */
   deriveSelfInstructions: typeof deriveSelfInstructions;
   /** The run's incremental context. */
   incrementalRunContext(
      compiled: RunPlan,
      run: Parameters<typeof incrementalRunContext>[1],
   ): IncrementalRunContext | undefined;
   /** The instructed build loop ({@link InstructedBuild.run}). */
   executeInstructedBuild: InstructedBuild["run"];
   /** One source's build ({@link buildSource}). */
   buildOneSource: (
      options: Parameters<typeof buildSource>[0],
   ) => ReturnType<typeof buildSource>;
   /** How a reclaim drops one run's entries ({@link Reclaimer.dropManifestEntries}). */
   dropManifestEntries: Reclaimer["dropManifestEntries"];
   /** See {@link ManifestCommitter.commit}. */
   commitManifest: ManifestCommitter["commit"];
   /** See {@link ManifestCommitter.autoLoad}. */
   autoLoadManifest: ManifestCommitter["autoLoad"];
}

/**
 * The collaborators a service is constructed with: some of them, or a
 * function of the real ones that returns some (to wrap a real step).
 */
export type RunCollaboratorOverrides =
   | Partial<RunCollaborators>
   | ((real: RunCollaborators) => Partial<RunCollaborators>);

/** What a create may ask of a run (see MaterializationService.createMaterialization). */
interface CreateMaterializationOptions {
   forceRefresh?: boolean;
   /**
    * Rebuild the in-scope incremental sources from scratch, ignoring their
    * recorded boundaries. Distinct from `forceRefresh`, which only defeats
    * skip-if-unchanged and never re-seeds.
    */
   reseed?: boolean;
   sourceNames?: string[];
   buildInstructions?: BuildInstruction[];
   referenceManifest?: ManifestReference[];
   /**
    * The caller-supplied incremental ledger (each entry a
    * `ManifestEntry.ledger` an earlier run reported). When present, even
    * empty, it is the whole ledger for the run; absent, each boundary is
    * read off the bound manifest.
    * Orchestrated-only; validated at create time.
    */
   ledger?: LedgerEntry[];
   /**
    * The `ledger` entries dropped as malformed, each by the table it named:
    * its source seeds under `ledger_entry_malformed`. Not validated against
    * the plan, since a dropped entry is as good as absent.
    */
   malformedLedger?: MalformedLedgerEntry[];
   /**
    * What initiated this run: `on_demand` (default, manual/API) or
    * `scheduler` (the standalone scheduler). Recorded on the run metadata.
    */
   trigger?: "on_demand" | "scheduler";
   /**
    * Caller context attached as query metadata to the build's statements.
    * Its `trigger` can express a publish, which `trigger` cannot; its
    * `runId` replaces the materialization id as the grouping id.
    */
   runContext?: components["schemas"]["RunContext"] | null;
   /**
    * The published version to build; omitted or empty, `latest`.
    * Resolved once, here, and carried to the background run, so a
    * `latest` that moves meanwhile never changes what this run builds.
    */
   versionId?: VersionRef;
   /**
    * The interrupted run this run resumes (run_resume.ts): recorded on the
    * run, and its swapped tables are kept rather than built.
    */
   resumeOf?: string;
   /**
    * The host's epoch (`buildInstructions.fence`): checked at each
    * in-place write and extract claim, and echoed in `metadata.fence`.
    * Absent, the run is not fenced.
    */
   fence?: number;
}

/** One run's arguments, as each stage of the build reads them. */
interface RunScope {
   telemetry: RunTelemetry;
   id: string;
   environmentName: string;
   packageName: string;
   opts: RunBuildOptions;
   signal: AbortSignal;
   orchestrated: boolean;
   mode: MaterializationMode;
   startedAt: number;
}

/**
 * A host's instructions split into its extracts' (checked against the
 * package's extract plan) and the rest; a problem is the create's 400.
 */
function extractInstructionsSplit(
   opts: Pick<RunBuildOptions, "buildInstructions">,
   pkg: { getExtractPlan?(): readonly PlannedExtract[] },
): ReturnType<typeof checkExtractInstructions> {
   const split = checkExtractInstructions(
      opts.buildInstructions ?? [],
      pkg.getExtractPlan?.() ?? [],
   );
   if (split.problems.length > 0) {
      throw new BuildInstructionsInvalidError(split.problems.join("; "));
   }
   return split;
}

/**
 * What an extract over stored tables reads in this run (docs/extracts.md,
 * "An extract over a stored source"): its query routed over the stored
 * tables the run built, carried or was handed, and each table it read with
 * the instant its rows are as of (the start of the run that built it, or of
 * the oldest table that run read). Refused, failing its build while the
 * previous generation serves, when an upstream has no table here, no leg
 * answers, the answer leaves an upstream unread or changes the columns, or
 * a table's age is unknown. Never the origin's raw rows.
 */
export async function storedReadFor(
   order: ExtractBuildOrder,
   run: Pick<RunScope, "startedAt" | "orchestrated">,
   target: RunTarget,
   derived: RunInstructions,
   built: Pick<InstructedBuildResult, "entries" | "readFrom">,
): Promise<StoredRead> {
   const p = order.planned;
   const upstreams = p.storedUpstreams ?? [];
   const held = (id: string) => built.entries[id]?.physicalTableName;
   const where = run.orchestrated
      ? "built in this run or named in its referenceManifest"
      : "built or carried in this run";
   const rollups = upstreams.filter((u) => u.origin === "rollup");
   for (const u of upstreams) {
      if (u.origin === "rollup" || held(u.sourceEntityId)) continue;
      throw new ExtractBuildRefusedError(
         `its stored upstream ${u.label} has no table ${where}: it is built over that table, never from the origin's raw rows`,
      );
   }
   if (rollups.length > 0 && !rollups.some((u) => held(u.sourceEntityId))) {
      throw new ExtractBuildRefusedError(
         `its stored upstream ${rollups[0].label} has no table ${where}: it is built over one, never from the origin's raw rows`,
      );
   }
   if (!target.pkg.storedReadOf) {
      throw new ExtractBuildRefusedError(
         "this server cannot route its query over stored tables",
      );
   }
   // Each table's anchor, as the run stamps it: its build's start, or the
   // oldest table that build read; a carried or untouched table keeps
   // its own. The query is routed over them stamped: a table with a bound
   // and no age reads as past it.
   const stamped = stampDataAsOf(
      built.entries,
      declaredFreshnessIndex(
         target.pkg.getBuildPlan({ mechanism: "stored" }),
         target.pkg.getExtractPlan?.(),
      ),
      new Set([
         ...Object.keys(derived.carried),
         ...Object.keys(derived.untouched ?? {}),
      ]),
      new Date(run.startedAt),
      built.readFrom,
   );
   const answered = await target.pkg.storedReadOf(p, stamped);
   if ("notAnswered" in answered) {
      if (answered.code === EXTRACT_GATE_REFUSAL) {
         throw new ExtractCallerDependentError(answered.notAnswered);
      }
      throw new ExtractBuildRefusedError(
         `${answered.notAnswered}: it is built over its stored upstreams' tables, never from the origin's raw rows`,
      );
   }
   const problem = storedAnswerProblem(
      answered.isLive ? { ...p, storedUpstreams: [] } : p,
      answered,
   );
   if (problem) throw new ExtractBuildRefusedError(problem);
   if (answered.isLive) {
      logger.warn(
         "Extract is built from its origin: a stored table it reads does not hold a field as its query gives it live",
         {
            target: p.target,
            queryName: p.queryName,
            modelPath: p.modelPath,
            skipped: answered.skipped,
         },
      );
      const { sql, compiled } = answered;
      return { sql, compiled, upstreams: [], isFromOrigin: true };
   }
   return {
      sql: answered.sql,
      compiled: answered.compiled,
      upstreams: [...answered.reads].sort().map((id) => {
         const entry = built.entries[id];
         const dataAsOf = stamped[id]?.dataAsOf;
         // The build read: its generation; an entry written before stored
         // generations (read until 1.0.0) is named by its builtAt.
         // deprecation:stored-entry-without-generation
         const generation = isGeneration(entry?.generation)
            ? entry.generation
            : undefined;
         if (
            !entry?.physicalTableName ||
            (generation === undefined && !entry.builtAt)
         ) {
            throw new ExtractBuildRefusedError(
               `the entry of the stored table it read at ${id} names no table or no generation`,
            );
         }
         if (dataAsOf === undefined) {
            throw new ExtractBuildRefusedError(
               `the stored table it read, ${entry.physicalTableName}, carries no dataAsOf, so its rows' age is unknown: ${run.orchestrated ? "send its entry's dataAsOf in the referenceManifest" : "rebuild it (a reseed)"}`,
            );
         }
         return {
            sourceEntityId: id,
            physicalTableName: entry.physicalTableName,
            ...(generation !== undefined ? { generation } : {}),
            ...(entry.builtAt ? { builtAt: entry.builtAt } : {}),
            dataAsOf,
         };
      }),
   };
}

/**
 * Why an extract over stored tables may not be built from `answered`, the
 * stored read its query routed to, or undefined: it runs on another
 * connection than its origin, answers other columns than it holds, or
 * leaves one of its stored upstreams unread (for rollups, every one of a
 * base), so it would read the origin's raw rows in that table's place. One
 * whose rows it takes only from another's table (`nested`) may be unread.
 */
export function storedAnswerProblem(
   p: Pick<PlannedExtract, "storedUpstreams" | "originConnection" | "columns">,
   answered: {
      connectionName: string | undefined;
      columns: readonly string[];
      reads: ReadonlySet<string>;
   },
): string | undefined {
   if (
      answered.connectionName !== undefined &&
      answered.connectionName !== p.originConnection
   ) {
      return `its query over the stored tables runs on ${answered.connectionName}, not its origin ${p.originConnection}`;
   }
   const planned = p.columns.map((c) => c.name);
   if (
      answered.columns.length !== planned.length ||
      answered.columns.some((c, i) => c !== planned[i])
   ) {
      return `its query over the stored tables answers the columns ${answered.columns.join(", ")}, where it holds ${planned.join(", ")}`;
   }
   const upstreams = (p.storedUpstreams ?? []).filter((u) => !u.nested);
   const rollups = upstreams.filter((u) => u.origin === "rollup");
   const unread = upstreams.find(
      (u) => u.origin !== "rollup" && !answered.reads.has(u.sourceEntityId),
   );
   const rollupUnread =
      rollups.length > 0 &&
      !rollups.some((u) => answered.reads.has(u.sourceEntityId));
   if (unread || rollupUnread) {
      return `its query over the stored tables does not read ${(unread ?? rollups[0]).label}'s table, so it would read the origin's raw rows in its place`;
   }
   return undefined;
}

/**
 * Every table a run means to build, as its record plans them: each stored
 * instruction the package's plan places on a connection, and each extract
 * generation.
 */
function plannedTargetsOf(
   target: RunTarget,
   derived: RunInstructions,
): PlannedTarget[] {
   const stored = placedInstructions(
      target.pkg.getBuildPlan({ mechanism: "stored" }),
      derived.instructions,
   );
   return [
      ...stored.map(
         ({ instruction, connectionName }): PlannedTarget => ({
            sourceEntityId: instruction.sourceEntityId,
            kind: "stored",
            address: instruction.sourceEntityId,
            ...(typeof instruction.generation === "number"
               ? { generation: instruction.generation }
               : {}),
            physicalTableName: instruction.physicalTableName,
            connectionName,
         }),
      ),
      ...derived.extracts.map((o) => extractTargetOf(o)),
   ];
}

/** The tables of the plan at a name that their author wrote, built by this run or not. */
function authorNamedTables(compiled: RunPlan): TableRecord[] {
   return Object.values(compiled.tables).flatMap(({ source }) =>
      hasAuthorTableName(compiled, source)
         ? [
              {
                 connectionName: source.connectionName,
                 physicalTableName: selfAssignTableName(source),
              },
           ]
         : [],
   );
}

/** The metadata by which a later run knows which file declares each of `addresses`. */
function ownersToRecord(
   { owners, files, pkg }: RunTarget,
   { keptForLeftOut = {}, keptOwners = {} }: RunInstructions,
   addresses: readonly string[],
): Record<string, TableOwners> {
   const planned: TableOwners = {
      ...tableOwnersOf(
         (pkg.getExtractPlan?.() ?? []).map(({ sourceID, sourceEntityId }) => [
            sourceID,
            sourceEntityId,
         ]),
         files,
      ),
      ...owners,
   };
   const known = addresses.flatMap((address) => {
      const owner =
         address in keptForLeftOut ? keptOwners[address] : planned[address];
      return owner ? [[address, owner] as const] : [];
   });
   return known.length > 0
      ? { [TABLE_OWNERS_KEY]: Object.fromEntries(known) }
      : {};
}

/** The query context every statement of a run carries. */
/**
 * A build scope's session path naming its run, `<kind>/<run id>`, so the
 * `application_name` a Postgres build session carries says which run sent
 * the statement. `<kind>` alone when the run is not known.
 */
function runScopedPath(kind: string, runId: string | undefined): string {
   return runId ? `${kind}/${runId}` : kind;
}

function runQueryContext(run: RunScope): QueryContext {
   const { id, environmentName, packageName, opts } = run;
   return {
      queryClass: "materialize",
      environment: environmentName,
      package: packageName,
      // The caller's trigger wins: it can express a publish.
      trigger: opts.runContext?.trigger ?? opts.trigger,
      // Always set, so a run's statements group in query history.
      runId: opts.runContext?.runId ?? id,
   };
}

/**
 * `pkg`, a version, once its inputs were checked for the run
 * (`MaterializationEnvironment.checkInputsForRun`). A check that fails, or a
 * run stopped while it waits, leaves the refusals found before.
 */
async function checkedForRun(
   environment: RunTarget["environment"],
   pkg: RunTarget["pkg"],
   signal: AbortSignal | undefined,
): Promise<RunTarget["pkg"]> {
   if (!environment.checkInputsForRun || signal?.aborted) return pkg;
   const stopped = Promise.withResolvers<RunTarget["pkg"]>();
   const stop = () => stopped.resolve(pkg);
   signal?.addEventListener("abort", stop, { once: true });
   try {
      return await Promise.race([
         environment.checkInputsForRun(pkg),
         stopped.promise,
      ]);
   } catch (error) {
      logger.warn("Could not check a version's inputs before a run", {
         packageName: pkg.getPackageName(),
         versionId: pkg.getVersionId(),
         code: errorCodeOf(error),
      });
      return pkg;
   } finally {
      signal?.removeEventListener("abort", stop);
   }
}

/** What a run's failure handling reads, set as the run goes. */
interface RunState {
   markedShared: boolean;
   packagePath: string | undefined;
   /** The package the run builds, once loaded. */
   target?: RunTarget;
   /**
    * Each instruction whose build started, in order, and whether the author
    * chose its table's name.
    */
   buildsStarted: { instruction: BuildInstruction; authorNamed: boolean }[];
   /**
    * Set when `latest` moved off the run's version as it committed: the run
    * settles CANCELLED, and its own version, which its load bound, is
    * rebound from the store too.
    */
   latestMovedAtCommit?: boolean;
   /**
    * Set just before the run's commit is sent. From then on its record alone
    * says whether it committed, so the run drops nothing itself.
    */
   commitSent?: boolean;
}

/** The package a run builds, loaded and compiled. */
interface RunTarget {
   environmentId: string;
   environment: Awaited<ReturnType<MaterializationHost["getEnvironment"]>>;
   versionId: string | undefined;
   /** The connections before the run compiled or read anything. */
   connectionsAtStart: ConnectionsAt | undefined;
   pkg: Awaited<ReturnType<RunTarget["environment"]["getPackage"]>>;
   owned: string | undefined;
   reader: ServingReader;
   compiled: RunPlan;
   /**
    * The sources the run's own plan refused, by sourceID: absent from
    * `compiled`, so an instruction naming one is failed with its refusal.
    */
   planRefusals: Record<string, RefusedSource>;
   /** The sources the run's own plan plans, by sourceID. */
   plannedSourceIDs: ReadonlySet<string>;
   /** The version's model files, and those of them that the run goes without. */
   files: RunFiles;
   /** The file that declares each table of the run's plan and each extract. */
   owners: TableOwners;
   /** What the run goes without, as its record says it. */
   omitted: OmittedInRun;
}

/** The files that the run goes without, as its record tells them. */
const leftOutTold = ({ files, pkg }: Pick<RunTarget, "files" | "pkg">) =>
   files.leftOut.map((file) => ({
      path: file.path,
      ...toldOf(file, pkg.publishesFile?.(file.path) === true),
   }));

/** A run's instructions, and what deriving them decided. */
interface RunInstructions {
   instructions: BuildInstruction[];
   carried: Record<string, ManifestEntry>;
   refused: Record<string, RefusedSource>;
   cleared: ReadonlyMap<string, EligibilityTier> | undefined;
   renamed: RenamedTable[];
   /** Pair tables rebuilt to run a leaf key check that could not run. */
   rebuiltToVerify?: ReadonlySet<string>;
   /** The extract generations the run builds, in the extract lane. */
   extracts: ExtractBuildOrder[];
   /**
    * Tables that came due and were carried because no stored table they
    * are built from has new data, with why (skip_unchanged_inputs.ts).
    */
   skipped?: Record<string, SkipReason>;
   /**
    * A standalone run of named sources: every entry of the most recent
    * manifest it neither builds nor carries itself (extracts included),
    * carried forward as it is, so what serves keeps serving. Empty otherwise.
    */
   untouched?: Record<string, ManifestEntry>;
   /** What the run may not build, decided once before it claims a table. */
   inputRefusals: InputRefusals;
   /**
    * Standalone: the most recent manifest's entries, read before the run
    * claims a table, for those that a build keeps once it is stopped.
    */
   prior?: Record<string, ManifestEntry>;
   /** Of `untouched`, the tables of the files that the run goes without. */
   keptForLeftOut?: Record<string, ManifestEntry>;
   /** By address, as recorded of `keptForLeftOut`. */
   keptOwners?: TableOwners;
}

/** What the instructed build returned. */
type InstructedBuildResult = Awaited<
   ReturnType<RunCollaborators["executeInstructedBuild"]>
>;

/** What a run's commit leaves for the steps after it. */
interface CommittedRun {
   served: Awaited<ReturnType<RunCollaborators["commitManifest"]>>;
   failures: ReturnType<typeof packageRelativeRun>["failures"];
   sourcesFailed: number;
}

/**
 * The skips that stood (skip_unchanged_inputs.ts): a table the ownership and
 * sandbox checks moved back to the build is rebuilt, not skipped. Logged as
 * `materialization.refresh.skipped` when any stood.
 */
function skipsThatStood(
   skipped: Readonly<Record<string, SkipReason>>,
   carried: Readonly<Record<string, ManifestEntry>>,
   run: Pick<RunScope, "environmentName" | "packageName" | "id">,
): Record<string, SkipReason> {
   const stood = Object.fromEntries(
      Object.entries(skipped).filter(([address]) => address in carried),
   );
   if (Object.keys(stood).length > 0) {
      logger.info("materialization.refresh.skipped", {
         environmentName: run.environmentName,
         packageName: run.packageName,
         runId: run.id,
         skipped: stood,
      });
   }
   return stood;
}

/**
 * Hold a run's carried tables to what is there now: one at the author's
 * `name=` is reused only while it is still marked as this package's
 * (table_ownership.ts); one in the package's in-memory sandbox only while
 * it still exists (a restart empties the sandbox). A table either check
 * moves back to the build is rebuilt: so are its readers, and a skip that
 * read it no longer stands. Returns the skips that stand.
 */
async function recheckCarried(run: {
   recheck: Record<string, BuildInstruction>;
   confirmExists: Record<string, BuildInstruction>;
   carried: Record<string, ManifestEntry>;
   instructions: BuildInstruction[];
   skipped: Record<string, SkipReason>;
   resettleSkips?: () => Record<string, SkipReason>;
   owner: ReturnType<typeof packageOwner>;
   siteContext: () => ReturnType<typeof tableSiteContext>;
}): Promise<Record<string, SkipReason>> {
   const before = run.instructions.length;
   if (Object.keys(run.recheck).length > 0) {
      await uncarryUnownedTables(
         run.recheck,
         run.carried,
         run.instructions,
         run.owner,
         run.siteContext(),
      );
   }
   if (Object.keys(run.confirmExists).length > 0) {
      await uncarryLostTables(
         run.confirmExists,
         run.carried,
         run.instructions,
         run.siteContext(),
      );
   }
   return run.instructions.length > before && run.resettleSkips
      ? run.resettleSkips()
      : run.skipped;
}

/**
 * The addresses a run rebuilt: its built entries less the ones it carried
 * (a skipped table among them) or left untouched. Only these clear a
 * recorded failure or skip (`noteRunOutcome`); a carried table keeps its own.
 */
export function rebuiltAddresses(
   entries: Readonly<Record<string, ManifestEntry>>,
   derived: Pick<RunInstructions, "carried" | "untouched">,
): string[] {
   return Object.keys(entries).filter(
      (id) => !(id in derived.carried) && !(id in (derived.untouched ?? {})),
   );
}

/**
 * How long deleting or unloading a package waits for its aborted runs to
 * settle. A run stops at its next check; a statement already sent to a
 * database that ignores the abort runs to its end first.
 */
const PACKAGE_RUNS_SETTLE_MS = 30_000;

/**
 * `error`, of a plan of `pkg` that did not compile, as the run fails with it: a
 * failure to retry where a connection the package reads cannot reach its
 * database now. The compile's error does not say that a lookup failed, and reads
 * as a mistake in the model, so it is replaced; a real mistake is told by the
 * next run. Any other error, and a stopped run's, is returned at once.
 */
export async function planFailureOf(
   error: unknown,
   pkg: Pick<
      MaterializationPackage,
      "getPackageName" | "getMalloyConnection" | "readsConnection"
   >,
   configured: Iterable<string> = [],
   signal?: AbortSignal,
): Promise<unknown> {
   if (
      !(error instanceof MalloyError || error instanceof ModelCompilationError)
   ) {
      return error;
   }
   for (const name of configured) {
      if (signal?.aborted) return error;
      if (!(await pkg.readsConnection?.(name))) continue;
      const failure = await pkg.getMalloyConnection(name).then(
         () => undefined,
         (failed: unknown) => databaseAccessFailure(failed),
      );
      if (!(failure instanceof ConnectionFailedError)) continue;
      logger.warn("A run's plan did not compile while a connection is away", {
         packageName: pkg.getPackageName(),
         connection: name,
         code: errorCodeOf(error),
      });
      return new ConnectionFailedError(
         `connection '${name}' could not reach its database, so nothing was built. Build again once the database answers`,
      );
   }
   return error;
}

/**
 * Orchestrates single-call materialization builds: the facade the controller,
 * the scheduler and main_server.ts call.
 *
 * On create the publisher either auto-runs (self-assigns physical names from
 * `#@ persist name=`, builds and auto-loads every persist source) or, given
 * `buildInstructions` derived from `Package.buildPlan`, builds into the
 * caller-assigned names without auto-loading the manifest. Both build in the
 * background and return the PENDING record immediately.
 *
 * At most one active materialization per (environment, package) is enforced
 * by the DB-level unique index on `materializations.active_key` (see
 * {@link MaterializationRepository}). Cancellation is cooperative via
 * AbortController.
 *
 * The work is its collaborators': {@link RunLifecycle} (the run state machine
 * and background runs), {@link TableClaims} (which tables an active run
 * writes), {@link InstructedBuild} and the tier adapters it reaches through
 * {@link SourceBuilder} (the build itself), {@link ManifestCommitter} (commit,
 * bind, read back) and {@link Reclaimer} (giving tables back, reached
 * directly as {@link MaterializationService.reclaimer}). The steps a run
 * takes through them are its {@link RunCollaborators}: the constructor takes
 * any of them in place of the real one, so a spec hands the service a build,
 * a tier or a commit of its own rather than replacing a method.
 */
export class MaterializationService {
   private readonly lifecycle: RunLifecycle;
   private readonly claims: TableClaims;
   private readonly committer: ManifestCommitter;
   /**
    * Giving tables back: the version lifecycle's hooks (main_server.ts) and
    * the startup sweep call it directly.
    */
   readonly reclaimer: Reclaimer;
   /**
    * Resumes a standalone run a crash or shutdown interrupted, once its
    * package next loads (run_resume.ts). Off until {@link configureResume}.
    */
   readonly resumer: RunResumer;
   /**
    * The tables each unsettled run in this process has started writing, by
    * run, so a retired run's drop keeps a table another run may have
    * rewritten since (Reclaimer.reclaimRetiredRunTables).
    */
   private readonly buildsInFlight = new Map<
      string,
      { environmentName: string; packageName: string; tables: string[] }
   >();
   /**
    * The steps a run takes: the constructor's, else the real ones. Specs
    * also drive a step through it.
    */
   readonly collaborators: RunCollaborators;

   constructor(
      private readonly host: MaterializationHost,
      overrides: RunCollaboratorOverrides = {},
   ) {
      const repository = () => this.repository;
      this.lifecycle = new RunLifecycle(repository);
      // A run a store sweep settled ends here, as a run that settles itself
      // does in its own telemetry.
      host.storageManager.onRunsSwept?.(recordSweptRuns);
      // The process that took the store fails and may resume this one's runs.
      host.storageManager.onStoreTakenOver?.(() => this.lifecycle.abortAll());
      this.claims = new TableClaims(repository);
      this.committer = new ManifestCommitter({
         repository,
         host,
         lifecycle: this.lifecycle,
         withTableLock: (environmentId, packageName, fn) =>
            this.claims.withTableLock(environmentId, packageName, fn),
      });
      this.reclaimer = new Reclaimer({
         repository,
         host,
         lifecycle: this.lifecycle,
         dropManifestEntries: (...args) =>
            this.collaborators.dropManifestEntries(...args),
         rebindLoadedVersions: (environmentName, packageName) =>
            this.committer.rebindLoadedVersions(environmentName, packageName),
         // The locks a run's start takes for its active-run check, in the
         // same order (see createMaterialization), so a reclaim never
         // decides while a run starts, and never waits on a run's start
         // while holding a lock that start needs.
         withRunLock: (
            environment,
            environmentId,
            packageName,
            versionId,
            fn,
         ) =>
            this.withRunLock(
               environment,
               environmentId,
               packageName,
               versionId,
               fn,
            ),
         withTableLock: (environmentId, packageName, fn) =>
            this.claims.withTableLock(environmentId, packageName, fn),
         withDropClaims: (environmentId, packageName, decide, drop) =>
            this.claims.withDropClaims(
               environmentId,
               packageName,
               decide,
               drop,
            ),
      });
      this.resumer = new RunResumer({
         store: repository,
         environmentIdOf: (name) => this.resolveEnvironmentId(name),
         create: (environmentName, packageName, options) =>
            this.createMaterialization(environmentName, packageName, options),
         stopping: () => this.lifecycle.interrupting,
         // The locks a reclaim of swept runs rewrites their metadata under
         // (Reclaimer.underPackageLocks), in the same order.
         underPackageLocks: async (environmentName, packageName, fn) => {
            const environment = await this.host.getEnvironment(
               parseEnvironmentName(environmentName),
               false,
            );
            const environmentId =
               await this.resolveEnvironmentId(environmentName);
            return this.withRunLock(
               environment,
               environmentId,
               packageName,
               undefined,
               () => this.claims.withTableLock(environmentId, packageName, fn),
            );
         },
      });
      const real = this.realCollaborators();
      this.collaborators = {
         ...real,
         ...(typeof overrides === "function" ? overrides(real) : overrides),
      };
   }

   /**
    * The locks a run's start takes for its active-run check, in the same
    * order (see createMaterialization): the package lock for an unversioned
    * run, the version's lock then the package's table lock for a version's.
    * A reclaim decides under them, and a run record's delete
    * ({@link deleteMaterialization}) takes them too.
    */
   private withRunLock<T>(
      environment: MaterializationEnvironment,
      environmentId: string,
      packageName: string,
      versionId: string | undefined,
      fn: () => Promise<T>,
   ): Promise<T> {
      if (versionId === undefined) {
         return environment.withPackageLock(packageName, fn);
      }
      const versions = environment.getVersionService();
      if (!versions) return fn();
      // A write of the version: a manifest bind waiting on the lock then
      // loads again rather than install a copy it loaded before this.
      const lock = versions.withVersionLockForWrite
         ? versions.withVersionLockForWrite.bind(versions)
         : versions.withVersionLock.bind(versions);
      return lock(packageName, versionId, () =>
         this.claims.withTableLock(environmentId, packageName, fn),
      );
   }

   /**
    * The real steps. Each reaches the others through
    * {@link collaborators}, so a replaced step is the one every run takes.
    */
   private realCollaborators(): RunCollaborators {
      return {
         runBuild: (...args) => this.runBuild(...args),
         deriveSelfInstructions,
         incrementalRunContext: (compiled, run) =>
            incrementalRunContext(compiled, run),
         executeInstructedBuild: (...args) =>
            new InstructedBuild({
               buildOneSource: (...a) =>
                  this.collaborators.buildOneSource(...a),
               tableNotOwned: async (environmentName, packageName, target) => {
                  await this.claims.markHeldElsewhere(
                     await this.resolveEnvironmentId(environmentName),
                     packageName,
                     "",
                     target,
                  );
                  await this.committer.rebindLoadedVersions(
                     environmentName,
                     packageName,
                  );
               },
            }).run(...args),
         // A build's statements go in its database's `build` lane. The build's
         // own signal stays the build's: its cleanup (a staging table's
         // DROP, the swap) must still run after a cancel, which a scope
         // signal would refuse; `signal: undefined` keeps a caller's out too.
         // The scope names the run's environment, as an extract's does, so a
         // DuckDB attach made under it reserves from the `build` pool of the
         // connection of that name in that environment.
         // Its path names the run, so a Postgres session's
         // `application_name` (`malloy-publisher/build/build/<run>`) finds
         // a statement a dead process left running. A statement waits
         // for a build session as long as a build statement may run, and a
         // stop or the run deadline ends a wait under way (`waitSignal`).
         buildOneSource: (options) =>
            withSessionScope(
               {
                  lane: "build",
                  path: runScopedPath(
                     "build",
                     options.buildMetadata?.publisherRunId,
                  ),
                  reservations: new Map(),
                  environment: options.environment.getEnvironmentName(),
                  signal: undefined,
                  waitSignal: options.signal,
                  waitUntil: buildSessionWaitUntil,
                  // Each Postgres backend the build's statements run on,
                  // recorded on its target before the statement is sent.
                  ...(options.checkpoint
                     ? {
                          onBuildSession: (backend) =>
                             options.checkpoint!.handles({ backend }),
                       }
                     : {}),
               },
               () => buildSource(options),
            ),
         dropManifestEntries: (...args) =>
            this.reclaimer.dropManifestEntries(...args),
         commitManifest: (...args) => this.committer.commit(...args),
         autoLoadManifest: (...args) =>
            withCompileReason("bind", () => this.committer.autoLoad(...args)),
      };
   }

   private get repository(): RunStore {
      return this.host.storageManager.getRepository();
   }

   // ==================== STATE MACHINE ====================

   /**
    * In-flight runs (the lifecycle's). Unread here: specs read it to wait for
    * or abort a background run.
    */
   protected get runningAbortControllers(): Map<string, AbortController> {
      return this.lifecycle.runningAbortControllers;
   }

   /** Runs in this process from hand-off until they settle (see RunLifecycle.runsInFlight). */
   get runsInFlight(): number {
      return this.lifecycle.runsInFlight;
   }

   private runInBackground(
      id: string,
      run: (signal: AbortSignal) => Promise<void>,
      // Called once the run has settled and its final status is recorded.
      onSettled?: () => void,
      owner?: { environmentName: string; packageName: string },
   ): void {
      this.lifecycle.runInBackground(id, run, onSettled, owner);
   }

   // ==================== QUERIES ====================

   /**
    * A package's runs, newest first. For a versioned package, the runs of one
    * version (the one named, or `latest`) and the runs from before its first
    * versioned publish, which still drive what a `scope: package` version
    * serves. An unversioned package lists every run.
    */
   async listMaterializations(
      environmentName: string,
      packageName: string,
      options?: { limit?: number; offset?: number; versionId?: VersionRef },
   ): Promise<Materialization[]> {
      const versionId = options?.versionId ?? VersionRef.LATEST;
      const environmentId = await this.resolveEnvironmentId(environmentName);
      // Naming no version of a package that has no `latest` yet (explicit
      // promotion, before the first move) lists every run.
      const versions = (
         await this.host.getEnvironment(
            parseEnvironmentName(environmentName),
            false,
         )
      ).getVersionService();
      const version =
         versionId.requested() === undefined &&
         versions !== null &&
         (await versions.latestOf(packageName)) === null
            ? null
            : await this.resolveRunVersion(
                 environmentName,
                 packageName,
                 versionId,
              );
      return this.repository.listMaterializations(environmentId, packageName, {
         limit: options?.limit,
         offset: options?.offset,
         ...(version !== null ? { version, includeUnversioned: true } : {}),
      });
   }

   /**
    * The published version a materialization request is about: the one it
    * names, or `latest`; null for an unversioned package. Resolved the way a
    * read is: a malformed id is 400, an unknown version 404 and an archived
    * one 410, and naming a version of a package that has none is 404.
    */
   private async resolveRunVersion(
      environmentName: string,
      packageName: string,
      versionId: VersionRef,
   ): Promise<string | null> {
      const environment = await this.host.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const versions = environment.getVersionService();
      if (!versions) {
         const named = versionId.requested();
         if (named !== undefined) {
            throw new PackageVersionError(
               "VERSION_NOT_FOUND",
               `Package ${packageName} has no version ${named}.`,
            );
         }
         return null;
      }
      // A configured package whose boot publish was refused is published
      // again first, so a run resolves the version that publish makes rather
      // than an unversioned slot that does not exist.
      await environment.publishRefusedConfiguredPackage(
         packageName,
         versionId.requested(),
      );
      return (
         (await versions.resolve(packageName, versionId.requested()))
            ?.versionId ?? null
      );
   }

   /**
    * `created_at` of the newest scheduler-fired materialization for a package,
    * or null if none. The standalone scheduler uses this on its first arm to
    * recover a fire missed during downtime (see MaterializationScheduler.arm).
    */
   async getLatestScheduledFireAt(
      environmentName: string,
      packageName: string,
      // One published version's fires; undefined, the package's.
      versionId?: string,
   ): Promise<Date | null> {
      const environmentId = await this.resolveEnvironmentId(environmentName);
      return this.repository.getLatestScheduledFireAt(
         environmentId,
         packageName,
         versionId,
      );
   }

   /**
    * The tables run `id` builds and how far each build got
    * (target_checkpoints.ts), for a run {@link getMaterialization} found.
    */
   async getMaterializationTargets(
      id: string,
   ): Promise<MaterializationTarget[]> {
      return this.repository.listMaterializationTargets(id);
   }

   /**
    * One run of the package. A run's id is unique, so with no `versionId` it
    * is found whichever version built it; naming a version also requires the
    * run to be that version's, or one from before any version existed.
    */
   async getMaterialization(
      environmentName: string,
      packageName: string,
      id: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<Materialization> {
      const environmentId = await this.resolveEnvironmentId(environmentName);
      // The version first, so an unknown or archived one says so (404/410,
      // with its reason) whatever the id.
      const named =
         versionId.requested() !== undefined
            ? await this.resolveRunVersion(
                 environmentName,
                 packageName,
                 versionId,
              )
            : null;
      const m = await this.repository.getMaterializationById(id);
      if (
         !m ||
         m.environmentId !== environmentId ||
         m.packageName !== packageName ||
         (named !== null && m.version !== null && m.version !== named)
      ) {
         throw new MaterializationNotFoundError(
            named !== null
               ? `Materialization ${id} not found for version ${named} of package ${packageName}`
               : `Materialization ${id} not found for package ${packageName}`,
         );
      }
      return m;
   }

   // ==================== CREATE + BUILD ====================

   /**
    * Create a materialization and build it in the background, returning the
    * PENDING record immediately. `buildInstructions` (orchestrated mode) are
    * validated synchronously against the compiled build plan, so a bad
    * instruction is rejected at create time rather than failing the background
    * run.
    *
    * The create is registered with the package's runs before its first
    * await, so a delete or unload of the package while it runs aborts it: a
    * create aborted before its run starts records CANCELLED and builds
    * nothing.
    */
   async createMaterialization(
      environmentName: string,
      packageName: string,
      options: CreateMaterializationOptions = {},
   ): Promise<Materialization> {
      // Here, not in a controller: the scheduler and the CLI's route reach
      // this too.
      refuseUnderSimulation("creating a materialization");
      const creating = this.lifecycle.beginCreate({
         environmentName,
         packageName,
      });
      try {
         return await this.createRun(
            environmentName,
            packageName,
            options,
            creating.signal,
         );
      } finally {
         creating.done();
      }
   }

   /** {@link createMaterialization}'s body; `retired` aborts it before the run starts. */
   private async createRun(
      environmentName: string,
      packageName: string,
      options: CreateMaterializationOptions,
      retired: AbortSignal,
   ): Promise<Materialization> {
      const {
         environmentId,
         environment,
         version,
         scope,
         versions,
         orchestrated,
         buildInstructions,
         sourceNames,
         ledger,
         malformedLedger,
      } = await this.resolveRunTarget(environmentName, packageName, options);
      // The names it builds, as the plan names them, and the ledger it
      // reads, its stale entries dropped.
      options = {
         ...options,
         sourceNames,
         ledger,
         ...(malformedLedger.length > 0 ? { malformedLedger } : {}),
      };

      // The slot the run holds while it is active. An auto-run of a `scope:
      // package` package writes the tables every version shares, so one runs
      // per package (unversioned packages included). A run that writes only
      // its own version's tables holds that version's slot, so versions build
      // side by side: under `scope: version` its tables carry its version, and
      // with buildInstructions the caller names them, as a host building one
      // version does.
      const lockVersion =
         version !== null && (orchestrated || scope === "version")
            ? version
            : undefined;

      const forceRefresh = options.forceRefresh ?? false;
      const reseed = options.reseed ?? false;
      const trigger = options.trigger ?? "on_demand";
      const metadata = {
         forceRefresh,
         // Recorded separately: it says whether an incremental source rebuilt
         // or advanced.
         reseed,
         sourceNames: options.sourceNames ?? null,
         mode: orchestrated ? "orchestrated" : "auto",
         trigger,
         ...(options.resumeOf ? { [RESUME_OF_KEY]: options.resumeOf } : {}),
         // The host's epoch, echoed so the host can refuse a stale run's
         // commit; only on a run that sent one.
         ...(orchestrated && options.fence !== undefined
            ? { [FENCE_KEY]: options.fence }
            : {}),
         // The wire Materialization has no version field, so the version a
         // run built rides its metadata, beside the scope that decided whose
         // tables it builds.
         ...(version !== null ? { versionId: version, scope } : {}),
         // A version's run with instructions writes these, while it is
         // active: no other active run of the package may (see
         // claimTables).
         ...(version !== null && orchestrated
            ? {
                 [WRITES_TABLES_KEY]: [
                    ...new Set(
                       buildInstructions!.map((i) => i.physicalTableName),
                    ),
                 ],
              }
            : {}),
      };

      // A fence older than one this server already recorded for the package:
      // a newer owner exists, so refused before anything is recorded. The
      // write-time checks are the guard; this answers early.
      if (orchestrated && options.fence !== undefined) {
         await this.refuseStaleFence(environmentId, packageName, options.fence);
      }

      const start = (): Promise<Materialization> =>
         this.startRun({
            environmentId,
            environment,
            environmentName,
            packageName,
            options,
            version,
            lockVersion,
            metadata,
            orchestrated,
            buildInstructions,
            forceRefresh,
            reseed,
            trigger,
            retired,
            // Only `latest` builds a `scope: package` package's shared tables
            // (resolveRunTarget), so its auto-run checks again once recorded.
            latestOf:
               version !== null &&
               versions &&
               !orchestrated &&
               scope === "package"
                  ? () => versions.latestOf(packageName)
                  : undefined,
         });

      // An unversioned package's run is created under the package's lock,
      // which a rebind from the store holds across its read and its bind
      // (Environment.rebindPackageFromStore, and a load's): the read either
      // sees this run active, and so binds no key check of a table it may
      // rewrite (runStoreBindingResolverFor), or the bind lands first, and this run
      // forgets what it bound before writing.
      if (version === null) {
         return environment.withPackageLock(packageName, start);
      }
      if (!versions) return start();
      // A version's run starts under that version's lock, which an archive
      // also takes: either the archive commits first and this answers 410, or
      // the run is registered first and the archive answers 409
      // VERSION_BUILDING. Archiving reclaims a version's tables, so it must
      // never overlap a run writing them. Then under the package's table
      // lock, so the tables a run with instructions claims are checked and
      // recorded as one step (see claimTables).
      return versions.withVersionLock(packageName, version, async () => {
         await versions.resolve(packageName, version);
         return this.claims.withTableLock(environmentId, packageName, start);
      });
   }

   /**
    * What a create builds: the run's version, its package and scope, refused
    * when an auto-run of a `scope: package` version is not its latest, and
    * the caller's instructions checked against the build plan.
    */
   private async resolveRunTarget(
      environmentName: string,
      packageName: string,
      options: CreateMaterializationOptions,
   ) {
      const environmentId = await this.resolveEnvironmentId(environmentName);

      const environment = await this.host.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const version = await this.resolveRunVersion(
         environmentName,
         packageName,
         options.versionId ?? VersionRef.LATEST,
      );
      const pkg = await environment.getPackage(
         parsePackageName(packageName),
         false,
         version !== null ? { versionId: VersionRef.parse(version) } : {},
      );
      // A package that serves an older model than its files (its last reload
      // refused them) is not run: the run would build the files the reload
      // refused. Refused here, a 409, so a schedule does not pile up failed
      // runs; the run itself checks again.
      if (
         version === null &&
         environment.getBuildRefusingReloads().has(packageName)
      ) {
         throw new BuildPlanUnavailableError(
            `Package ${packageName} serves an older model than its files: its last reload refused them. Fix the files and reload the package, then run again.`,
         );
      }
      // Whose tables a version's run builds (see domain/serving_line.ts).
      const scope =
         version !== null
            ? (pkg.getPackageMetadata().scope ?? "package")
            : null;

      // Named as the plan it was sent names its sources.
      const buildInstructions = options.buildInstructions?.map((i) =>
         i.sourceID === undefined
            ? i
            : {
                 ...i,
                 sourceID: inCompileFolder(i.sourceID, pkg.getPackagePath()),
              },
      );
      // The caller's ledger, less the entries validateInstructions finds
      // stale; and what the controller dropped as malformed, with the stale
      // entries whose source seeds for it.
      let ledger = options.ledger;
      const malformedLedger = [...(options.malformedLedger ?? [])];
      const orchestrated = buildInstructions !== undefined;
      // A package or version bound to a host manifest serves the host's
      // tables, and a version a host has bound serves its manifest or live
      // (Environment.isHostOwned): a run's own tables are never applied to
      // either (Environment.loadRunManifest), so an auto-run would build
      // tables it cannot serve. Refused before anything is built, as the
      // scheduler skips it; a host building into tables it names
      // (buildInstructions) is what such a package's runs are for.
      if (!orchestrated && environment.isHostOwned(pkg)) {
         const manifestLocation = pkg.getPackageMetadata().manifestLocation;
         const target =
            version !== null
               ? `Version ${version} of package ${packageName}`
               : `Package ${packageName}`;
         throw new MaterializationConflictError(
            manifestLocation
               ? version !== null
                  ? `${target} is bound to a host manifest (${redactLocation(manifestLocation)}): its tables are served from a host manifest, so a local run would build tables it cannot serve. Pass buildInstructions to build into tables the host names.`
                  : `${target} is bound to a host manifest (${redactLocation(manifestLocation)}): its tables are served from a host manifest, so a local run would build tables it cannot serve. Clear its manifestLocation to build here, or pass buildInstructions to build into tables the host names.`
               : `${target} has been bound or built by a host: it serves the host's manifest or live, never a local run's tables, so a local run would build tables it cannot serve. Pass buildInstructions to build into tables the host names.`,
            undefined,
            // Lasts until the binding is cleared: a retry fails the same way.
            false,
         );
      }
      const versions = environment.getVersionService();
      const latest =
         version !== null && versions && !orchestrated && scope === "package"
            ? await versions.latestOf(packageName)
            : null;
      if (latest !== null && version !== latest) {
         // A `scope: package` table is the package's, shared by its versions
         // under one self-assigned name, and `latest` is what serves it. An
         // auto-run of another version would rebuild it from that version's
         // definition under `latest`'s feet. With no `latest` yet (explicit
         // promotion, before the first `PUT …/latest`) nothing serves the
         // table, so a version is built before it is promoted.
         throw new PackageVersionError(
            "VERSION_NOT_LATEST",
            `Version ${version} of package ${packageName} is not its latest, and its materialization scope is "package": it shares the package's tables, which an auto-run builds only for the latest version. Make it latest and build it, publish a version with tables of its own ("materialization": { "scope": "version" } in publisher.json), or pass buildInstructions to build into tables you name.`,
         );
      }
      // The one plan, extracts included. One whose extracts are still being
      // planned refuses the run before it starts, retryably (503,
      // Retry-After): a standalone run builds the extracts it names, and
      // instructions are checked against them.
      const plan = pkg.getBuildPlan();
      // A standalone run of named sources builds only what it names: a name
      // the package does not declare would build nothing and read as done.
      // A persisted view or query may be named as its author wrote it.
      const sourceNames =
         !orchestrated && options.sourceNames?.length
            ? declaredSourceNames(
                 options.sourceNames,
                 pkg.isBuildPlanUnavailable() ? null : plan,
                 packageName,
              )
            : options.sourceNames;
      if (orchestrated) {
         // Validate against the plan the run will build from: a connection
         // edit re-derives it (build_plan_connection_refresh.spec.ts).
         await pkg.whenBuildPlanCurrent();
         // Never against a plan that failed to derive: after a failed
         // re-derivation the pre-edit plan is gone, and validating against
         // nothing would let stale ledger entries through to the build.
         if (pkg.isBuildPlanUnavailable()) {
            throw new BuildPlanUnavailableError(
               `The build plan of package ${packageName} could not be derived, so the build instructions cannot be checked against it. Reload the package to derive it again.`,
            );
         }
         // One named before an edit led its connection to another database is
         // refused here, and the rest are held to the plan made since.
         const moved = new Set(await pkg.replanMovedExtracts?.());
         const instructed = buildInstructions
            .map((i) => i.sourceEntityId)
            .filter((address) => moved.has(address));
         if (instructed.length > 0) {
            throw new ExtractOriginChangedError(instructed);
         }
         // An extract's instructions are held to the extract contract (its
         // generation, table, destination, mode and the entries it starts
         // from); the rest to the build plan's.
         const split = checkExtractInstructions(
            buildInstructions,
            pkg.getExtractPlan?.() ?? [],
         );
         if (split.problems.length > 0) {
            throw new BuildInstructionsInvalidError(split.problems.join("; "));
         }
         // Before the plan's checks, which a run of extracts alone skips: no
         // run may carry a retired ledger entry past this point.
         refuseRetiredLedgerPlaces(options.ledger);
         // A run of extracts alone needs no stored-table plan.
         if (split.extracts.length === 0 || split.others.length > 0) {
            const validated = validateInstructions(
               pkg.getBuildPlan({ mechanism: "stored" }),
               split.others,
               options.ledger,
               options.reseed ?? false,
            );
            ledger = validated.ledger;
            const log = { environmentName, packageName };
            malformedLedger.push(...droppedStaleEntries(validated.stale, log));
         }
         // A stored table lives only in its source's own connection: a
         // reference into a storage destination names no table a run reads.
         // The field is off the wire type; an older host may still send it.
         for (const ref of options.referenceManifest ?? []) {
            const destination = (ref as { storageDestinationName?: unknown })
               .storageDestinationName;
            if (destination === undefined || destination === null) continue;
            throw new BuildInstructionsInvalidError(
               `Manifest reference for '${ref.sourceEntityId}' names storageDestinationName '${String(destination)}', which is retired: a stored table lives only in its source's own connection.`,
            );
         }
         if (version !== null) {
            // One table, two writers in one run: it would hold the last
            // one's rows under both definitions.
            const seen = new Set<string>();
            for (const i of buildInstructions) {
               const table = leafKey(i.physicalTableName);
               if (seen.has(table)) {
                  throw new BuildInstructionsInvalidError(
                     `buildInstructions name table ${i.physicalTableName} more than once; give each source a table of its own.`,
                  );
               }
               seen.add(table);
            }
         }
      }
      return {
         environmentId,
         environment,
         version,
         scope,
         versions,
         orchestrated,
         buildInstructions,
         sourceNames,
         ledger,
         malformedLedger,
      };
   }

   /**
    * Record the run PENDING, unless another run holds its slot or a table it
    * names, and start its build in the background.
    */
   private async startRun(args: {
      environmentId: string;
      environment: RunTarget["environment"];
      environmentName: string;
      packageName: string;
      options: CreateMaterializationOptions;
      version: string | null;
      lockVersion: string | undefined;
      metadata: Record<string, unknown>;
      orchestrated: boolean;
      buildInstructions: BuildInstruction[] | undefined;
      forceRefresh: boolean;
      reseed: boolean;
      trigger: "on_demand" | "scheduler";
      /** Aborted when the package retired while this create ran. */
      retired: AbortSignal;
      /**
       * The package's `latest`, read again once the record is written, for
       * a run only `latest` may make.
       */
      latestOf?: () => Promise<string | null>;
   }): Promise<Materialization> {
      const {
         environmentId,
         environment,
         environmentName,
         packageName,
         options,
         version,
         lockVersion,
         metadata,
         orchestrated,
         buildInstructions,
         forceRefresh,
         reseed,
         trigger,
         retired,
         latestOf,
      } = args;
      const active = await this.repository.getActiveMaterialization(
         environmentId,
         packageName,
         lockVersion,
      );
      if (active) {
         throw this.lifecycle.activeConflict(
            packageName,
            active.id,
            active.version,
         );
      }
      if (version !== null && orchestrated) {
         await this.claims.assertTablesFree(
            environmentId,
            packageName,
            tableNamesIn(metadata, WRITES_TABLES_KEY),
            undefined,
            true,
         );
      }

      let created: Materialization;
      try {
         created = await this.repository.createMaterialization(
            environmentId,
            packageName,
            "PENDING",
            metadata,
            // A version's run records its version and slot; a package with
            // no versions passes neither.
            ...(version !== null || lockVersion !== undefined
               ? [{ version, lockVersion }]
               : []),
         );
      } catch (err) {
         if (err instanceof DuplicateActiveMaterializationError) {
            const winner = await this.repository.getActiveMaterialization(
               environmentId,
               packageName,
               lockVersion,
            );
            throw this.lifecycle.activeConflict(
               packageName,
               winner?.id,
               winner?.version,
            );
         }
         throw err;
      }
      // The package was deleted or unloaded while the record was written
      // (its abort found no run to stop), or before this start took the
      // package's lock (a create that began after the delete's last abort
      // found the package lock-free, then queued on the lock the delete
      // held): either way none starts. A version's start has already
      // re-resolved the version under its lock.
      if (
         retired.aborted ||
         (version === null && !environment.hasLoadedPackage(packageName))
      ) {
         // Aborted by the server's shutdown: interrupted, not cancelled.
         if (interruptedByShutdown(retired)) {
            return this.lifecycle.transition(
               created.id,
               "FAILED",
               this.lifecycle.interruptedSettle(created.metadata),
            );
         }
         return this.lifecycle.transition(created.id, "CANCELLED", {
            completedAt: new Date(),
            error: "Cancelled",
         });
      }
      // `latest` was read before this record existed, and a move stops only
      // the runs it finds recorded (abortNonLatestPackageBuilds). Read again
      // now: either the move's stop finds this record, or this read finds the
      // move. A read that fails starts nothing either.
      if (latestOf !== undefined) {
         const latest = await latestOf().catch((error: unknown) => {
            logger.warn(
               "Could not read the package's latest version once a build of it was recorded; the build does not start",
               {
                  environmentName,
                  packageName,
                  versionId: version,
                  code: errorCodeOf(error),
               },
            );
            return undefined;
         });
         if (latest === undefined || (latest !== null && latest !== version)) {
            if (latest !== undefined) {
               logger.info(
                  "Not starting a build of a version that is no longer latest: latest moved while the build was being created",
                  { environmentName, packageName, versionId: version, latest },
               );
            }
            return this.lifecycle.transition(created.id, "CANCELLED", {
               completedAt: new Date(),
               error: "Cancelled",
            });
         }
      }

      // Registered before the version's lock is released (see below), and
      // released once the run has settled.
      const release =
         version !== null
            ? environment.registerVersionBuild(packageName, version)
            : environment.registerUnversionedBuild?.(packageName);
      this.runInBackground(
         created.id,
         (signal) =>
            withSpan(
               "publisher.materialization.build",
               {
                  "malloy.package": packageName,
                  "publisher.materialization.id": created.id,
                  // `run_mode`: `mode` on a query is how its tables came
                  // to be (`malloy.materialization.mode`), another list.
                  "publisher.materialization.run_mode": orchestrated
                     ? "orchestrated"
                     : "auto",
               },
               () =>
                  // The run's epoch reaches each write it fences.
                  withRunFence(orchestrated ? options.fence : undefined, () =>
                     this.collaborators.runBuild(
                        created.id,
                        environmentName,
                        packageName,
                        {
                           sourceNames: options.sourceNames,
                           forceRefresh,
                           reseed,
                           buildInstructions,
                           // Orchestrated-only: an auto-run reads its
                           // boundaries off its own committed manifests.
                           ledger: orchestrated ? options.ledger : undefined,
                           ...(orchestrated && options.malformedLedger?.length
                              ? { malformedLedger: options.malformedLedger }
                              : {}),
                           referenceManifest: options.referenceManifest,
                           trigger,
                           runContext: options.runContext ?? undefined,
                           version,
                           ...(options.resumeOf
                              ? { resumeOf: options.resumeOf }
                              : {}),
                        },
                        signal,
                     ),
                  ),
            ),
         release,
         { environmentName, packageName },
      );
      return created;
   }

   /**
    * Refuse a run whose host fence is older than the newest this server has
    * recorded on a run of the package (FENCE_STALE, 422): a newer owner
    * exists. Per worker; the write-time checks hold across workers.
    */
   private async refuseStaleFence(
      environmentId: string,
      packageName: string,
      fence: number,
   ): Promise<void> {
      const newest = await this.repository.newestMaterializationHostFence(
         environmentId,
         packageName,
      );
      if (newest !== undefined && newest > fence) {
         throw new FenceStaleError(
            `This run's fence ${fence} is older than fence ${newest}, which a run of package ${packageName} on this server already carried: a newer owner of the package exists. Send the current epoch.`,
            fence,
            newest,
         );
      }
   }

   /**
    * Single-call build, shared by auto-run and orchestrated mode. Compiles the
    * package build plan, derives the build instructions (self-assigned for
    * auto-run; caller-supplied for orchestrated), builds the instructed sources
    * into their physical tables, and commits the manifest. Auto-run additionally
    * loads the fresh manifest into the package models; orchestrated leaves
    * distribution to the caller.
    */
   private runBuild(
      ...args: Parameters<RunCollaborators["runBuild"]>
   ): Promise<void> {
      const [id, environmentName, packageName, opts] = args;
      const telemetry = new RunTelemetry(
         id,
         opts.buildInstructions !== undefined ? "orchestrated" : "auto",
         packageName,
         { environmentName, version: opts.version },
      );
      // Every source event of the run, however deep, belongs to this run.
      return withRunTelemetry(telemetry, () =>
         this.buildRun(telemetry, ...args),
      );
   }

   /** {@link runBuild}'s body, inside the run's telemetry. */
   private async buildRun(
      telemetry: RunTelemetry,
      id: string,
      environmentName: string,
      packageName: string,
      opts: RunBuildOptions,
      signal: AbortSignal,
   ): Promise<void> {
      const orchestrated = opts.buildInstructions !== undefined;
      const state: RunState = {
         // Set once this run has recorded the shared tables it rebuilds: from
         // then on, a failure must rebind the other loaded versions too.
         markedShared: false,
         // Where the package is on this server, once known: a whole-run failure
         // names its files package-relative too (see packageRelativeRun).
         packagePath: undefined,
         buildsStarted: [],
      };
      const mode: MaterializationMode = telemetry.mode;
      const startedAt = telemetry.startedAtMs;
      const run: RunScope = {
         telemetry,
         id,
         environmentName,
         packageName,
         opts,
         signal,
         orchestrated,
         mode,
         startedAt,
      };

      try {
         // Persisted so the UI can compute a duration.
         await this.repository.updateMaterialization(id, {
            startedAt: new Date(startedAt),
         });

         const target = await this.loadRunPackage(run, state);
         state.target = target;
         const { environmentId, pkg, compiled } = target;

         // Assembled BEFORE the instructions because skip-if-unchanged consults
         // it: an incremental source is exempt from the carry-forward below.
         const incremental = this.collaborators.incrementalRunContext(
            compiled,
            {
               environmentId,
               packageName,
               materializationId: id,
               // Never `forceRefresh`: every scheduled fire sets it, which
               // would make a schedule all full rebuilds.
               reseed: opts.reseed ?? false,
               now: new Date(startedAt),
               ledger: opts.ledger,
               ...(opts.malformedLedger
                  ? { malformedLedger: opts.malformedLedger }
                  : {}),
            },
         );
         if (incremental) {
            incremental.upstreamTypes = upstreamTypesOf(compiled, pkg);
            withBoundTables(incremental, pkg, {
               echoed: opts.ledger !== undefined,
               orchestrated,
               referenceManifest: opts.referenceManifest,
            });
            await this.withReseedRecords(incremental, {
               environmentId,
               packageName,
               id,
            });
         }

         const derived = await this.withUntouchedCarried(
            run,
            target,
            await this.deriveRunInstructions(run, target, incremental),
         );
         const { instructions } = derived;
         // A table whose input is refused is not written: its older entries
         // and key checks stand.
         const written = instructions.filter(
            (i) => !derived.inputRefusals.addresses.has(i.sourceEntityId),
         );
         await this.claimRunTables(run, target, written, state);
         // This run derived the package's plan again, and has recorded what
         // it writes: what the package's swept runs owe goes now.
         await this.reclaimSweptRunTables(environmentName, packageName, {
            id,
            writes: instructions.map((i) => i.physicalTableName),
         });

         telemetry.started(
            runTriggerOf({
               trigger: opts.trigger,
               runContextTrigger: opts.runContext?.trigger,
               orchestrated,
            }),
            instructions.length,
         );
         // Auto-run's refusals never reach the build loop, which counts the
         // rest of the run's sources.
         for (const refusal of Object.values(derived.refused)) {
            reportSourceRefused(
               {
                  kind: buildKindOf(compiled, refusal.sourceID),
                  tier: "database",
                  sourceName: refusal.name,
               },
               refusal.reason,
            );
         }

         const addresses = written.map(({ sourceEntityId }) => sourceEntityId);
         await this.forgetKeyChecks(run, pkg, addresses);

         const built = await this.runInstructedBuild(
            run,
            target,
            derived,
            incremental,
            state,
         );
         await this.replanWhereDefinitionChanged(run, target, built.failures);
         // The warehouse may have moved since the package's plan was
         // derived (a `name=` schema created after the load): a source this
         // run's plan built that the package's plan refused would serve
         // live from it until a reload. Derive it again first, so the bind
         // below, and a host's bind of this run's manifest, can admit it.
         await this.replanWhereRunPlans(run, target);
         const committed = await this.commitRun(
            run,
            target,
            derived,
            built,
            state,
         );
         // The failures as the run records them: package-relative, redacted.
         pkg.noteRunOutcome?.(
            rebuiltAddresses(built.entries, derived),
            committed.failures,
            derived.skipped,
         );
         // The extensions this run rebuilt for want of a record of their
         // parent's build, which the package warns about until a run proves
         // them again.
         if (incremental) {
            pkg.setUnprovenGenerations?.(incremental.unprovenGenerations ?? []);
         }
         await this.finishCommittedRun(run, target, derived, committed, state);
      } catch (err) {
         const outcome = outcomeFor(signal);
         telemetry.finished(outcome, err);
         if (state.packagePath !== undefined && err instanceof Error) {
            err.message = packageRelativeText(err.message, state.packagePath);
            // Each source's reason on the failed run's manifest, as a
            // committed run names them.
            const failed = failedRunManifestOf(err);
            if (failed && state.target) {
               await this.replanWhereDefinitionChanged(
                  run,
                  state.target,
                  failed.failures,
               );
            }
            if (failed) {
               // failedRunManifestOf found it on an error that carries one.
               const relative = packageRelativeRun(
                  {
                     entries: {},
                     failures: failed.failures,
                     refused: failed.refusedSources ?? {},
                  },
                  state.packagePath,
               );
               withFailedRunManifest(err as BuildRunFailedError, {
                  failures: relative.failures,
                  refusedSources: relative.refused,
                  omitted: state.target?.omitted,
               });
               // A failed run commits no table, so it clears no failure.
               state.target?.pkg.noteRunOutcome?.([], relative.failures);
            }
         }
         await this.rebindAfterFailedRun(run, state);
         await this.reclaimIfRetired(run, state);
         throw err;
      } finally {
         this.buildsInFlight.delete(id);
      }
   }

   /**
    * A rollup that `run` may rewrite in place no longer holds what its bound key
    * check said. It is forgotten before any table is written, so a run that fails
    * part-way never leaves a check bound over rows it did not read. The run's own
    * commit binds what it checks.
    */
   private async forgetKeyChecks(
      { environmentName, packageName }: RunScope,
      pkg: RunTarget["pkg"],
      addresses: readonly string[],
   ): Promise<void> {
      if (pkg.isCompiledOnKeysOf(addresses)) {
         // The store gives no passed check of a table while a run writes it.
         await this.committer.rebindLoadedVersions(
            environmentName,
            packageName,
         );
      }
      pkg.forgetKeyUniqueness(addresses);
   }

   /**
    * A run that failed or was stopped may have rebuilt some shared tables.
    * Its record stays, so rebinding now leaves those tables unbound for
    * every loaded version, as a restart would: its own version too when its
    * load had already bound them (a commit `latest` moved off).
    */
   private async rebindAfterFailedRun(
      run: RunScope,
      state: RunState,
   ): Promise<void> {
      const { environmentName, packageName, opts } = run;
      if (
         (!state.markedShared && !state.latestMovedAtCommit) ||
         opts.version === null
      ) {
         return;
      }
      await this.committer.rebindLoadedVersions(
         environmentName,
         packageName,
         state.latestMovedAtCommit ? undefined : opts.version,
      );
   }

   /** Record that `run` started writing `table` (see buildsInFlight). */
   private buildInFlight(run: RunScope, table: string): void {
      const { id, environmentName, packageName } = run;
      let entry = this.buildsInFlight.get(id);
      if (!entry) {
         entry = { environmentName, packageName, tables: [] };
         this.buildsInFlight.set(id, entry);
      }
      entry.tables.push(table);
   }

   /**
    * Give back the tables the package's swept runs wrote
    * (Reclaimer.reclaimSweptRunTables), keeping the ones this process's runs
    * of it are writing. Called each time the package's build plan is
    * derived: by its load (main_server.ts) and by each of its runs, `run`,
    * whose own tables are kept whether or not its record names them (an
    * orchestrated run's records none). Never throws.
    */
   reclaimSweptRunTables(
      environmentName: string,
      packageName: string,
      run?: { id: string; writes: readonly string[] },
   ): Promise<void> {
      return this.reclaimer.reclaimSweptRunTables({
         environmentName,
         packageName,
         ...(run ? { runId: run.id } : {}),
         // A load (not a run) resumes what its interrupted runs owe, once
         // their repair has settled, before their tables are reclaimed: the
         // resume, active and not yet recorded, keeps them until it claims
         // the ones it keeps.
         ...(run
            ? {}
            : {
                 afterRepair: () =>
                    this.resumer.resumePackage(environmentName, packageName),
              }),
         inFlight: () => [
            ...(run?.writes ?? []),
            ...[...this.buildsInFlight.values()]
               .filter(
                  (other) =>
                     other.environmentName === environmentName &&
                     other.packageName === packageName,
               )
               .flatMap((other) => other.tables),
         ],
      });
   }

   /**
    * A run its package's delete or unload aborted gives back, before it
    * settles, the tables its builds may have written: once the package goes
    * nothing serves them. A run that has sent its commit leaves them to its
    * record and a later reclaim. An auto-run only: a host's tables are its
    * own. Never throws.
    */
   private async reclaimIfRetired(
      run: RunScope,
      state: RunState,
   ): Promise<void> {
      const { id, environmentName, packageName, orchestrated, signal } = run;
      const target = state.target;
      if (
         orchestrated ||
         state.commitSent ||
         !signal.aborted ||
         !this.lifecycle.isRetiring(id) ||
         target === undefined ||
         state.buildsStarted.length === 0
      ) {
         return;
      }
      const { environment, environmentId, pkg } = target;
      // A table at the author's `name=` may have stood before this run
      // wrote it, and a reader outside Malloy may rely on it: kept.
      const kept = state.buildsStarted.filter((b) => b.authorNamed);
      if (kept.length > 0) {
         logger.info(
            "Keeping the tables at an author's name= that a retired run wrote",
            {
               runId: id,
               packageName,
               tables: kept.map((b) => b.instruction.physicalTableName),
            },
         );
      }
      await this.reclaimer.reclaimRetiredRunTables({
         environment,
         environmentName,
         environmentId,
         packageName,
         runId: id,
         // Stored entries alone: an extract's generations are reclaimed by
         // the generational rule (reclaimer.ts), never as write targets.
         targets: writeTargetsFor(
            pkg.getBuildPlan({ mechanism: "stored" }),
            state.buildsStarted
               .filter((b) => !b.authorNamed)
               .map((b) => b.instruction),
         ),
         // The package is still loaded: a retire stops its runs first.
         connectionFor: (name) => pkg.getMalloyConnection(name),
         inFlightElsewhere: [...this.buildsInFlight]
            .filter(
               ([runId, other]) =>
                  runId !== id &&
                  other.environmentName === environmentName &&
                  other.packageName === packageName,
            )
            .flatMap(([, other]) => other.tables),
      });
   }

   /**
    * The package a run builds, loaded (its version's, or the unversioned
    * one) and compiled; a `#@ persist` source the build walk dropped
    * refuses the run.
    */
   private async loadRunPackage(
      run: RunScope,
      state: RunState,
   ): Promise<RunTarget> {
      const { environmentName, packageName, opts, signal } = run;
      const environmentId = await this.resolveEnvironmentId(environmentName);
      const environment = await this.host.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const versionId = opts.version ?? undefined;
      const connectionsAtStart = environment.connectionsNow?.();
      let pkg = await environment.getPackage(
         parsePackageName(packageName),
         false,
         versionId !== undefined
            ? { versionId: VersionRef.parse(versionId) }
            : {},
      );
      if (versionId !== undefined) {
         pkg = await checkedForRun(environment, pkg, signal);
      }
      state.packagePath = pkg.getPackagePath();
      // The version whose own runs this run reuses from and builds into
      // (`scope: version`); undefined, the package's shared ones.
      const owned = versionId !== undefined ? ownedVersionOf(pkg) : undefined;
      // Whose runs this run reuses from: its own under `scope: version`,
      // the package's shared ones otherwise (see ServingReader).
      const reader: ServingReader =
         versionId !== undefined ? { versionId, owned } : {};

      // A published version's tree never changes, so compiling it needs
      // no lock; an unversioned package's can be replaced under it.
      const compilePlan = () =>
         withCompileReason("build_plan", () =>
            planForRun(pkg, signal, packageName),
         ).catch(async (error: unknown) => {
            throw await planFailureOf(
               error,
               pkg,
               connectionsAtStart?.names,
               signal,
            );
         });
      const {
         runPlan: compiled,
         packagePlan,
         files = NO_FILES,
      } = versionId !== undefined
         ? await compilePlan()
         : await environment.withPackageLock(packageName, compilePlan);

      // An invalid annotation fails the package's load, so a package that
      // reaches a run has none: one source's mistake never refuses the
      // whole run. What can reach one is the files on disk changed since the
      // load: a save the load refused (the package serves its last good
      // model, stale). The run builds from those files, so it is refused
      // until they are fixed, rather than build what the load refused. A
      // version's files never change; only the unversioned package a reload
      // replaces can be stale.
      const stale =
         versionId === undefined &&
         environment.getBuildRefusingReloads().has(packageName);
      // The load gate's own text, so the run and the load agree.
      const invalid = runPlanGateText(packagePlan, {
         versionScoped: owned !== undefined,
      });
      if (stale || invalid) {
         throw new BadRequestError(
            `Package ${packageName} is not built: ` +
               (invalid
                  ? `its files carry an invalid annotation, which its load refuses:\n${invalid}`
                  : "its files changed and its last reload refused them, " +
                    "so it serves an older model") +
               `\nFix the files and reload the package, then run again.`,
         );
      }
      return {
         environmentId,
         environment,
         versionId,
         connectionsAtStart,
         pkg,
         owned,
         reader,
         compiled,
         planRefusals: packagePlan.plan?.refusedSources ?? {},
         plannedSourceIDs: new Set(
            Object.keys(packagePlan.plan?.sources ?? {}),
         ),
         files,
         owners: tableOwnersOf(
            Object.entries(packagePlan.plan?.sources ?? {}).map(
               ([sourceID, { sourceEntityId }]) => [sourceID, sourceEntityId],
            ),
            files,
         ),
         omitted: omittedInRun(files.leftOut, packagePlan.plan),
      };
   }

   /**
    * The run's instructions: the caller's, with the upstream entries they
    * reference, or an auto-run's own, with what it carries forward, refuses
    * and renames.
    */
   private async deriveRunInstructions(
      run: RunScope,
      target: RunTarget,
      incremental: IncrementalRunContext | undefined,
   ): Promise<Omit<RunInstructions, "inputRefusals">> {
      const { id, environmentName, packageName, opts, orchestrated } = run;
      const { environmentId, environment, pkg, owned, reader, compiled } =
         target;
      let instructions: BuildInstruction[];
      // Tables built under readable names in place of an earlier run's,
      // reclaimed once this run commits (Reclaimer.reclaimRenamedTables).
      let renamed: RenamedTable[] = [];
      let rebuiltToVerify: ReadonlySet<string> | undefined;
      let skipped: Record<string, SkipReason> = {};
      let carried: Record<string, ManifestEntry>;
      let derivedRefused: Record<string, RefusedSource> = {};
      let clearedTiers: ReadonlyMap<string, EligibilityTier> | undefined;
      if (orchestrated) {
         // An extract's instructions build in the extract lane
         // (extractOrders).
         instructions = extractInstructionsSplit(opts, pkg).others;
         // Seed with the caller's upstream references so a persist upstream
         // built in a prior run resolves to its table instead of recomputing
         // live (ManifestCommitter.seedFromReferences).
         carried = await this.committer.seedFromReferences(
            opts.referenceManifest,
            pkg,
            environment.boundManifestSnapshot?.(pkg),
            // Every instruction, an extract's too: a bound extract this run rebuilds is not carried.
            opts.buildInstructions ?? [],
            { environmentId, packageName, excludeId: id, reader },
         );
      } else {
         // Skip-if-unchanged: reuse tables from the most recent manifest for
         // sources whose sourceEntityId is unchanged. Read under
         // `forceRefresh` too, where nothing is carried: the entries still
         // decide each table's name (an incremental source keeps the name
         // its ledger is keyed by, a readable name stays put).
         const priorEntries = await this.committer.mostRecentEntries(
            environmentId,
            packageName,
            id,
            reader,
         );

         // Each incremental source's newest entry, over the bound
         // manifest's: a run of some sources binds a manifest naming only
         // those, while an extension's last read and its parent's last
         // build are on the newest entry of each (incremental_upstream.ts),
         // and a table a delta advances is held to its contract by it.
         const incrementalPriors = incremental
            ? await this.committer.newestIncrementalEntries(
                 environmentId,
                 packageName,
                 id,
                 reader,
              )
            : {};
         if (incremental) {
            const newest = Object.entries(incrementalPriors);
            incremental.boundParentReads = new Map([
               ...(incremental.boundParentReads ?? []),
               ...boundParentReads(newest),
            ]);
            incremental.boundEntries = new Map([
               ...(incremental.boundEntries ?? []),
               ...incrementalEntriesOf(newest),
            ]);
            // Each source's boundary is its newest entry's, read through
            // supersession: never the package binding's, which may name a
            // table another version has since rebuilt under another
            // definition (a delta onto it would mix the two).
            incremental.boundLedger = indexBoundLedger(
               Object.values(incrementalPriors),
            );
         }
         // Every generation a run of the package recorded writing, so the
         // minter never hands out one a run swapped in and never committed.
         const writtenGenerations = await this.committer.writtenGenerations(
            environmentId,
            packageName,
            id,
         );
         // A resume names again the generation of each table the run it
         // resumes swapped into place, so it keeps that table.
         const resumedGenerations = opts.resumeOf
            ? (await resumedTargetsOf(this.repository, opts.resumeOf)).map(
                 (t) => ({ address: t.address, generation: t.generation! }),
              )
            : [];
         let recheck: Record<string, BuildInstruction>;
         let confirmExists: Record<string, BuildInstruction>;
         let resettleSkips: (() => Record<string, SkipReason>) | undefined;
         const freshness = declaredFreshnessIndex(
            pkg.getBuildPlan({ mechanism: "stored" }),
         );
         // Each table it keeps (carried, or advanced by a delta), held to
         // its contract as it is now: one altered since the bind is
         // rebuilt in full, never carried and built over; an advanced one
         // not read is reseeded. A forced run is held too: it carries
         // nothing, but its incremental sources still take a delta (only
         // `reseed` rebuilds them), so it reads the tables those advance.
         const hold = pkg.holdCarriedToContracts
            ? (kept: Readonly<Record<string, ManifestEntry>>) =>
                 pkg.holdCarriedToContracts!(kept, { signal: run.signal })
            : undefined;
         ({
            instructions,
            carried,
            refused: derivedRefused,
            cleared: clearedTiers,
            recheck = {},
            confirmExists = {},
            renamed = [],
            rebuiltToVerify,
            skipped = {},
            resettleSkips,
         } = await deriveHoldingCarried(
            (incompatible) =>
               this.collaborators.deriveSelfInstructions(
                  compiled,
                  opts.sourceNames,
                  priorEntries,
                  incremental,
                  {
                     environmentName,
                     packageName,
                     packagePath: pkg.getPackagePath(),
                     ...(owned !== undefined ? { ownedVersion: owned } : {}),
                  },
                  {
                     forceRefresh: opts.forceRefresh ?? false,
                     // A stored table whose entry has no anchor (built
                     // before tables were stamped) is rebuilt too, window
                     // or none: every stored entry carries its dataAsOf.
                     pastWindow: (sourceEntityId, prior) =>
                        (prior.extract === undefined &&
                           prior.dataAsOf === undefined) ||
                        pastDeclaredWindow(
                           prior,
                           freshness.factsAt(sourceEntityId),
                           new Date(run.startedAt),
                        ),
                     upstreams: {
                        windowSecondsAt: (address) =>
                           freshness.factsAt(address)?.freshnessWindowSeconds,
                        upstreamsOf: (address) =>
                           freshness.upstreamsOf(address),
                        at: new Date(run.startedAt),
                     },
                     incompatible,
                     incrementalPriors,
                     writtenGenerations,
                     resumedGenerations,
                  },
               ),
            () => incompatibleTablesOf(pkg, priorEntries),
            hold,
            packageName,
         ));
         const siteContext = () =>
            tableSiteContext({
               compiled,
               environment,
               buildMetadata: {
                  packageMaterialization: pkg.getMaterializationConfig(),
                  context: runQueryContext(run),
                  publisherRunId: run.id,
               },
            });
         skipped = await recheckCarried({
            recheck,
            confirmExists,
            carried,
            instructions,
            skipped,
            resettleSkips,
            owner: packageOwner(environmentName, packageName),
            siteContext,
         });
         // Last, so a table moved back to the build has its stamp read too.
         await mintPastStamps(
            instructions,
            compiled,
            resumedGenerations,
            siteContext(),
         );
      }
      const stood = skipsThatStood(skipped, carried, run);
      return {
         instructions,
         carried,
         refused: derivedRefused,
         cleared: clearedTiers,
         renamed,
         ...(rebuiltToVerify ? { rebuiltToVerify } : {}),
         ...(Object.keys(stood).length > 0 ? { skipped: stood } : {}),
         extracts: await this.extractOrders(run, target),
      };
   }

   /**
    * `planned`, with the {@link InputRefusals} its build stops at, and what a
    * standalone run of named sources leaves untouched
    * (`RunInstructions.untouched`): it writes a whole manifest all the same,
    * so every entry of the most recent one it neither builds nor carries is
    * carried forward as it is. So is, on any standalone run, the entry of a
    * table it does not write because an input is refused: that table goes on
    * answering. A host's run keeps none: its manifest is the host's.
    */
   private async withUntouchedCarried(
      run: RunScope,
      target: RunTarget,
      planned: Omit<RunInstructions, "inputRefusals">,
   ): Promise<RunInstructions> {
      const { id, packageName, opts, orchestrated } = run;
      const inputRefusals = await inputRefusalsOf(
         target.pkg,
         target.compiled,
         planned.instructions,
         planned.extracts,
      );
      const { addresses } = inputRefusals;
      const derived = {
         ...planned,
         // A table not written is not renamed, so its old one is kept.
         renamed: planned.renamed.filter(
            (r) => !addresses.has(r.sourceEntityId),
         ),
         inputRefusals,
      };
      const named = (opts.sourceNames?.length ?? 0) > 0;
      if (orchestrated) return derived;
      const { entries: prior, metadata } =
         await this.committer.mostRecentManifest(
            target.environmentId,
            packageName,
            id,
            target.reader,
         );
      const keptOwners = tableOwnersIn(metadata);
      const kept = keptForLeftOut(prior, keptOwners, target.files, [
         ...plannedTargetsOf(target, derived),
         ...Object.values(derived.carried),
         ...authorNamedTables(target.compiled),
      ]);
      return {
         ...derived,
         prior,
         keptForLeftOut: kept,
         keptOwners,
         untouched: {
            ...kept,
            ...(named
               ? untouchedEntries(
                    prior,
                    derived.carried,
                    derived.instructions,
                    derived.extracts,
                    target,
                 )
               : {}),
            ...Object.fromEntries(
               Object.entries(prior).filter(
                  ([address]) =>
                     addresses.has(address) && !(address in derived.carried),
               ),
            ),
         },
      };
   }

   /**
    * The extract generations the run builds: a host's, as its instructions
    * name them (checked when the run was created), or, for a standalone
    * run, every extract the package declares at its next generation, each
    * one's generation and mode picked from its prior entries, the
    * destination's tables and the catalog's tagged snapshots.
    */
   private async extractOrders(
      run: RunScope,
      target: RunTarget,
   ): Promise<ExtractBuildOrder[]> {
      const { id, packageName, opts, orchestrated } = run;
      const { environmentId, environment, pkg, reader } = target;
      if (orchestrated) return extractInstructionsSplit(opts, pkg).extracts;
      await pkg.planUndecidedExtracts?.();
      const planned = pkg.getExtractPlan?.() ?? [];
      if (planned.length === 0) return [];
      return autoExtractOrders(
         planned,
         await this.committer.mostRecentEntries(
            environmentId,
            packageName,
            id,
            reader,
         ),
         {
            environment,
            signal: run.signal,
            runId: id,
            reseed: opts.reseed ?? false,
            sourceNames: opts.sourceNames ?? null,
         },
      );
   }

   /**
    * Before a version's run writes a table, claim what it writes; for the
    * package's shared tables, also mark older entries superseded and rebind
    * the other loaded versions.
    */
   /**
    * Where an incremental run records each full rebuild before its swap
    * (`noteReseed`, a `rebuilt` write record at the generation it writes),
    * and, for a host's run that echoes no ledger, the bound boundaries less
    * any whose table a run here rebuilt in full since its build. A
    * standalone run's boundaries are read through the same records later
    * (newestIncrementalEntries).
    */
   private async withReseedRecords(
      incremental: IncrementalRunContext,
      run: { environmentId: string; packageName: string; id: string },
   ): Promise<void> {
      const { environmentId, packageName, id } = run;
      incremental.noteReseed = (record) => this.claims.recordReseed(id, record);
      if (!incremental.boundLedger || !incremental.boundEntries) return;
      const rebuilt = await this.committer.rebuiltSince(
         environmentId,
         packageName,
         id,
      );
      incremental.boundLedger = indexBoundLedger(
         [...incremental.boundEntries].flatMap(([address, e]) =>
            !e.ledger ||
            !rebuilt({
               physicalTableName: e.ledger.physicalTableName,
               address: e.builtAddress ?? address,
               generation: isGeneration(e.generation)
                  ? e.generation
                  : undefined,
               builtAt: e.builtAt,
            })
               ? [e]
               : [],
         ),
      );
   }

   private async claimRunTables(
      run: RunScope,
      target: RunTarget,
      instructions: BuildInstruction[],
      state: RunState,
   ): Promise<void> {
      const { id, environmentName, packageName, orchestrated } = run;
      const { environmentId, versionId, pkg, owned } = target;
      // An auto-run of a version of a `scope: package` package rebuilds,
      // source by source, the tables every version of the package reads.
      // Before it does, it claims them, and marks every older run's
      // entries for them superseded: whatever happens to this run, those
      // tables will no longer hold what the older entries say. Then every
      // other loaded version is rebound, so none reads rows this run's
      // definition builds (a version that cannot be rebound is unloaded).
      // A version's run with instructions, likewise: its tables were
      // claimed when it was created, and another version's run may have
      // built one of them from another definition.
      if (
         versionId !== undefined &&
         instructions.length > 0 &&
         (orchestrated || owned === undefined)
      ) {
         if (orchestrated) {
            await this.claims.withTableLock(environmentId, packageName, () =>
               this.claims.markSuperseded(
                  environmentId,
                  packageName,
                  id,
                  instructions,
               ),
            );
         } else {
            await this.claims.claimTables(
               environmentId,
               packageName,
               id,
               instructions,
               {
                  supersede: true,
                  targets: writeTargetsFor(
                     pkg.getBuildPlan({ mechanism: "stored" }),
                     instructions,
                  ),
               },
            );
         }
         state.markedShared = true;
         await this.committer.rebindLoadedVersions(
            environmentName,
            packageName,
            versionId,
         );
      } else if (versionId !== undefined && instructions.length > 0) {
         // An auto-run of a `scope: version` version builds tables of its
         // own, named for the version. It claims them all the same: the
         // claim, not the naming, keeps another active run off them, since
         // a run with instructions may name any table. No other run reads
         // them, so nothing is superseded or rebound.
         // It also records where each table lives, which its manifest says
         // only once it commits: the version's archive reclaims the tables
         // of a run that failed or was cancelled part-way from this.
         await this.claims.claimTables(
            environmentId,
            packageName,
            id,
            instructions,
            {
               supersede: false,
               targets: writeTargetsFor(
                  pkg.getBuildPlan({ mechanism: "stored" }),
                  instructions,
               ),
            },
         );
      } else if (!orchestrated && instructions.length > 0) {
         // An unversioned package's auto-run holds the package's one slot,
         // so no other run writes its tables. It records where each lives
         // all the same, as every auto-run does: a sweep that fails the run
         // mid-way leaves them to the next plan derivation
         // (Reclaimer.reclaimSweptRunTables).
         await this.claims.recordTargets(
            environmentId,
            packageName,
            id,
            instructions,
            writeTargetsFor(
               pkg.getBuildPlan({ mechanism: "stored" }),
               instructions,
            ),
         );
      }
   }

   /**
    * The builder of the run's extract generations (extract_build.ts), in
    * the run's one walk (run_walk.ts): each built after the stored tables
    * its query reads, over `stored`, the stored tables built or carried so
    * far, beneath what a run of named sources leaves untouched.
    */
   private extractBuilderFor(
      run: RunScope,
      target: RunTarget,
      derived: RunInstructions,
      stored: StoredSoFar,
      targets: RunTargets,
   ): MechanismBuilder {
      const { environment } = target;
      const builder = extractBuilder(derived.extracts, {
         targets,
         owner: packageOwner(run.environmentName, run.packageName),
         environment,
         managedSchemas: async (connection) =>
            new Set(
               [
                  ...(managedSchemasOf(
                     await environment.getMalloyConnection(connection),
                  ) ?? MAIN_ONLY),
               ].map((s) => s.toLowerCase()),
            ),
         originConnection: (name) => target.pkg.getMalloyConnection(name),
         ...(target.pkg.extractPackageFilesChanged
            ? {
                 packageFilesChanged: (planned) =>
                    target.pkg.extractPackageFilesChanged!(planned),
              }
            : {}),
         originChanged: async (planned) => {
            // One set back while the run reads leads where it did, and its
            // rows may not.
            const moved =
               target.connectionsAtStart &&
               environment.movedConnectionsSince?.(target.connectionsAtStart);
            return (
               Object.keys(planned.readsFrom ?? {}).find((name) =>
                  moved?.has(name),
               ) ?? (await target.pkg.extractConnectionChanged?.(planned))
            );
         },
         refusedBefore: (planned) =>
            derived.inputRefusals.extracts.get(planned.target) ??
            refusedStoredUpstream(
               planned.storedUpstreams ?? [],
               stored.inputRefusals(),
            ),
         places: target.pkg.extractPlaces?.(),
         // One over stored tables is judged only now that they are there.
         refusedInput: (planned, compiled) =>
            target.pkg.extractBuildRefusal?.(planned, compiled),
         refusedUpstream: async (upstream) =>
            target.pkg.extractUpstreamRefusal?.(upstream),
         ...(target.pkg.describeExtractOrigin
            ? { describeOrigin: target.pkg.describeExtractOrigin }
            : {}),
         signal: run.signal,
         now: () => new Date(),
         // auto mode reseeds an incremental build that cannot extend its
         // base; a host's run fails it, and the host reseeds.
         reseedInRun: !run.orchestrated,
         storedRead: (order) =>
            storedReadFor(order, run, target, derived, {
               // Never the kept table of a source this run was to build.
               entries: {
                  ...Object.fromEntries(
                     Object.entries(derived.untouched ?? {}).filter(
                        ([address]) =>
                           !derived.inputRefusals.addresses.has(address),
                     ),
                  ),
                  ...stored.entries(),
               },
               readFrom: stored.readFrom(),
            }),
         buildMetadata: {
            packageMaterialization: target.pkg.getMaterializationConfig(),
            context: runQueryContext(run),
            publisherRunId: run.id,
         },
      });
      // An extract's reads of its origin go in the `build` lane: each node's
      // build in a scope of its own (AsyncLocalStorage, so it is the async
      // build that carries it), its reservations its own, as builds are
      // serial. Its DuckDB attach reserves from the `build` pool of the
      // origin connection of that name in the run's environment, and a
      // read waits for a build session as a materialize build's does.
      return {
         ...builder,
         build: (node: ExtractNode) =>
            withSessionScope(
               {
                  lane: "build",
                  path: runScopedPath("extract", run.id),
                  reservations: new Map(),
                  environment: run.environmentName,
                  signal: undefined,
                  waitSignal: run.signal,
                  waitUntil: buildSessionWaitUntil,
               },
               () => builder.build(node),
            ),
      };
   }

   /**
    * The instructed build of the run's tables, of every mechanism, in one
    * walk, with its uniqueness ledger. A run of named sources carries
    * forward what it did not touch, beneath what it built. A run that wrote
    * nothing at all, and failed an extract, fails as a run whose every
    * source failed does. So does one that goes without a file, and whose
    * manifest would name no table but those kept for such files.
    */
   private async runInstructedBuild(
      run: RunScope,
      target: RunTarget,
      derived: RunInstructions,
      incremental: IncrementalRunContext | undefined,
      state: RunState,
   ): Promise<InstructedBuildResult> {
      // Every table the run means to build, recorded before it builds any
      // (target_checkpoints.ts). A run whose record cannot be written
      // builds nothing.
      const targets = new RunTargets(
         this.repository,
         run.id,
         target.environmentId,
      );
      await targets.plan(plannedTargetsOf(target, derived));
      // A resume keeps the tables the run it resumes swapped into place.
      const resumed = run.opts.resumeOf
         ? await resumedTargetsOf(this.repository, run.opts.resumeOf)
         : undefined;
      let extracts: MechanismBuilder | undefined;
      let built = await this.executeInstructedBuild(
         run,
         target,
         derived,
         incremental,
         state,
         derived.extracts.length === 0
            ? undefined
            : (stored) => {
                 extracts = this.extractBuilderFor(
                    run,
                    target,
                    derived,
                    stored,
                    targets,
                 );
                 return [extracts];
              },
         targets,
         resumed,
      );
      const kept = keptWhereRefused(derived.prior ?? {}, built.failures);
      // An extract of a file that does not compile can be built all the same.
      derived.untouched = Object.fromEntries(
         Object.entries({ ...derived.untouched, ...kept }).filter(
            ([address]) => !(address in built.entries),
         ),
      );
      derived.renamed = derived.renamed.filter(
         (r) => !(r.sourceEntityId in kept),
      );
      built = {
         ...built,
         entries: { ...derived.untouched, ...built.entries },
      };
      const leftOut = leftOutTold(target);
      const extractFailures = extracts?.failures() ?? {};
      const refused = new Set([
         ...derived.inputRefusals.addresses,
         ...Object.keys(kept),
      ]);
      if (
         Object.keys(built.entries).every((address) => refused.has(address)) &&
         Object.keys(extractFailures).length > 0
      ) {
         throw withFailedRunManifest(
            new BuildRunFailedError(
               [
                  ...(leftOut.length > 0 ? [nothingBuiltWithout(leftOut)] : []),
                  ...Object.values(built.failures).map((f) => f.reason),
               ].join("; "),
               combineRetryable([
                  ...leftOut.map(({ canRetry }) => canRetry),
                  ...Object.values(built.failures).map((f) => f.retryable),
               ]),
            ),
            { failures: built.failures },
         );
      }
      if (
         !run.orchestrated &&
         leftOut.length > 0 &&
         Object.entries(built.entries).every(
            ([address, entry]) => derived.keptForLeftOut?.[address] === entry,
         )
      ) {
         throw withFailedRunManifest(
            new BuildRunFailedError(
               nothingBuiltWithout(leftOut),
               combineRetryable(leftOut.map(({ canRetry }) => canRetry)),
            ),
            { failures: built.failures },
         );
      }
      return built;
   }

   /** The instructed build of the run's tables (InstructedBuild.run). */
   private async executeInstructedBuild(
      run: RunScope,
      target: RunTarget,
      derived: RunInstructions,
      incremental: IncrementalRunContext | undefined,
      state: RunState,
      otherBuilders: InstructedBuildOptions["otherBuilders"],
      targets: RunTargets,
      resumed: ResumedTargets | undefined,
   ): Promise<InstructedBuildResult> {
      const { id, packageName, opts, signal, orchestrated } = run;
      const { environmentId, environment, pkg, compiled } = target;
      const {
         instructions,
         carried,
         refused: derivedRefused,
         cleared: clearedTiers,
         rebuiltToVerify,
      } = derived;
      // An instruction is checked against the plan the package serves
      // (validateInstructions); the run's own plan may have refused its
      // source since (judged against tables bound after the served plan was
      // derived), and then holds no table for it.
      const refusedAtPlan = planRefusalOf(
         pkg.getBuildPlan({ mechanism: "stored" })?.sources ?? {},
         target.planRefusals,
      );
      return await this.collaborators.executeInstructedBuild({
         refusedAtPlan,
         leftOutOf: ({ sourceID, sourceEntityId }) => {
            const { sources = {} } =
               pkg.getBuildPlan({ mechanism: "stored" }) ?? {};
            const id =
               sourceID ??
               Object.keys(sources).find(
                  (each) => sources[each].sourceEntityId === sourceEntityId,
               );
            const file = id && declaringFile(id);
            return leftOutTold(target).find(({ path }) => path === file);
         },
         buildRefusal: (source) =>
            derived.inputRefusals.sources.get(source.sourceID),
         ...(pkg.buildRefusal
            ? { buildRefusalNow: (...of) => pkg.buildRefusal!(...of) }
            : {}),
         compiled,
         environment: withPackageScope(environment, pkg),
         instructions,
         seedEntries: carried,
         signal,
         owner: orchestrated ? { environmentId, packageName } : undefined,
         buildMetadata: {
            // Optional: a lighter package surface resolves without a
            // package-level layer.
            packageMaterialization: pkg.getMaterializationConfig(),
            context: runQueryContext(run),
            publisherRunId: run.id,
         },
         incremental,
         priorRefusals: Object.values(derivedRefused),
         clearedTiers,
         ...(rebuiltToVerify ? { rebuiltToVerify } : {}),
         targets,
         ...(resumed
            ? {
                 resumed,
                 recordResumeMove: (record: WriteTarget) =>
                    this.claims.recordWrite(run.id, record),
              }
            : {}),
         // The repair's own check, read fresh as each build asks.
         committedBuild: async (build) =>
            this.reclaimer.committedBuildOf(
               environment,
               (await readRunHistory(
                  this.repository,
                  environmentId,
                  packageName,
               )) ?? [],
            )(build),
         hostInstructed: orchestrated,
         freshness: (() => {
            const index = declaredFreshnessIndex(
               pkg.getBuildPlan({ mechanism: "stored" }),
            );
            return {
               windowSecondsAt: (address: string) =>
                  index.factsAt(address)?.freshnessWindowSeconds,
               at: new Date(run.startedAt),
            };
         })(),
         // Auto-run only: Publisher owns every write to its tables, so it
         // can tell a joined table that has not changed since a check
         // passed. A host's tables are its own.
         uniqueness: orchestrated
            ? undefined
            : await (async () => {
                 const prior = opts.forceRefresh
                    ? undefined
                    : await this.priorUniquenessMetadata(
                         environmentId,
                         packageName,
                         id,
                      );
                 return new UniquenessLedger(
                    prior ? uniquenessPassesIn(prior) : undefined,
                    id,
                 );
              })(),
         // Fresh on each ask: a run committed since the run began may name
         // the table.
         packageRuns: async () =>
            (await readRunHistory(
               this.repository,
               environmentId,
               packageName,
            )) ?? [],
         onBuildStarted: (instruction, authorNamed) => {
            state.buildsStarted.push({ instruction, authorNamed });
            this.buildInFlight(run, instruction.physicalTableName);
         },
         ...(otherBuilders ? { otherBuilders } : {}),
      });
   }

   /**
    * See {@link RunTarget.pkg}'s `replanWhereRunPlans`. Never fails the run:
    * its tables are built, and a plan not derived again serves them live.
    */
   private async replanWhereRunPlans(
      run: RunScope,
      target: RunTarget,
   ): Promise<void> {
      try {
         await target.pkg.replanWhereRunPlans?.(target.plannedSourceIDs);
      } catch (err) {
         logger.warn(
            "Could not re-derive the build plan for the sources a run built that it refused",
            {
               packageName: run.packageName,
               code: errorCodeOf(err),
            },
         );
      }
   }

   /**
    * See {@link RunTarget.pkg}'s `replanWhereDefinitionChanged`, for the
    * sources `failures` reports `definition_changed`. Before the run
    * settles, so a host that reads the plan on its answer reads the
    * addresses those sources compile to now. Never changes the run's
    * answer: each stays `definition_changed`.
    */
   private async replanWhereDefinitionChanged(
      run: RunScope,
      target: RunTarget,
      failures: Readonly<Record<string, SourceFailure>>,
   ): Promise<void> {
      const dispatched = Object.values(failures)
         .filter((failure) => failure.code === "definition_changed")
         .map((failure) => failure.sourceEntityId);
      if (dispatched.length === 0) return;
      try {
         await target.pkg.replanWhereDefinitionChanged?.(dispatched);
      } catch (err) {
         logger.warn(
            "Could not re-derive the build plan for the sources a run found compiling to other addresses",
            {
               packageName: run.packageName,
               code: errorCodeOf(err),
            },
         );
      }
   }

   /**
    * Commit the run's manifest, its files named package-relative, and for an
    * auto-run load it into the package before the run reports done.
    */
   private async commitRun(
      run: RunScope,
      target: RunTarget,
      derived: RunInstructions,
      built: InstructedBuildResult,
      state: RunState,
   ): Promise<CommittedRun> {
      const { id, packageName, opts, signal, orchestrated, mode, startedAt } =
         run;
      const { environment, versionId, pkg, connectionsAtStart } = target;
      // What the run built may hold rows of either database, at addresses
      // that name the first, so none of it is recorded. Nothing is read from
      // a connection past here: an edit later than this changes no row.
      if (
         connectionsAtStart !== undefined &&
         environment.connectionsMovedSince?.(connectionsAtStart, pkg)
      ) {
         throw new Error(
            "A connection this run builds from was edited to point elsewhere while it ran, so its tables were not recorded. Run it again, from the build plan as it is now.",
         );
      }
      const { carried, renamed } = derived;
      // A declaration the plan refused holds no table in it, so deriving a
      // standalone run's instructions never met it: named here, with its
      // reason. A host reads it off the plan it instructs from.
      let derivedRefused = {
         ...(orchestrated
            ? {}
            : planRefusalsOf(target.planRefusals, opts.sourceNames)),
         ...derived.refused,
      };
      const {
         entries: builtEntries,
         failures: builtFailures,
         sourcesRefused: instructedRefused,
         refusedSources: builtRefused = {},
         uniquenessChecks,
      } = built;

      // What the run records names the package's files package-relative: a
      // compile error in a reason has the server's own path.
      const {
         entries,
         failures,
         refused: refusedInstructed,
      } = packageRelativeRun(
         {
            entries: builtEntries,
            failures: builtFailures,
            refused: builtRefused,
         },
         pkg.getPackagePath(),
      );
      derivedRefused = packageRelativeRun(
         { entries: {}, failures: {}, refused: derivedRefused },
         pkg.getPackagePath(),
      ).refused;

      // A table that was kept was not built, though it has an entry.
      const refusedInputs = new Set(
         [
            ...derived.inputRefusals.addresses,
            ...Object.keys(derived.untouched ?? {}),
         ].filter((address) => !(address in carried)),
      );
      const { sourcesBuilt, sourcesFailed, sourcesReused } = tallySources(
         entries,
         failures,
         carried,
         new Map<string, number | undefined>([
            ...derived.instructions
               .filter((i) => !refusedInputs.has(i.sourceEntityId))
               .map((i): [string, number | undefined] => [
                  i.sourceEntityId,
                  isGeneration(i.generation) ? i.generation : undefined,
               ]),
            ...derived.extracts.map((o): [string, number] => [
               o.planned.sourceEntityId,
               o.generation,
            ]),
         ]),
      );
      // Auto-run refusals ride the run's free-form metadata, not the manifest
      // a strict-schema caller parses. Orchestrated refusals are in
      // `failures`, where that caller already looks, unless an eligible
      // sibling built their table or another outcome holds their address
      // (then in `refusedSources`).
      const sourcesRefused =
         Object.keys(derivedRefused).length + instructedRefused;
      const durationMs = Date.now() - startedAt;
      // Every run, standalone or a host's, stamps each database entry's
      // `dataAsOf`, which the bind ages it from and an extract over the
      // table reads its age from, and nothing else about its freshness:
      // the declaration alone decides that (domain/freshness.ts).
      const freshnessIndex = declaredFreshnessIndex(
         pkg.getBuildPlan({ mechanism: "stored" }),
         pkg.getExtractPlan?.(),
      );
      const committedEntries = stampDataAsOf(
         entries,
         freshnessIndex,
         // A table left untouched is as old as it was, as a carried one is.
         new Set([
            ...Object.keys(carried),
            ...Object.keys(derived.untouched ?? {}),
         ]),
         new Date(startedAt),
         built.readFrom,
      );
      // A host built this version: it owns it from now on, as a bind would
      // make it (Environment.isHostOwned), so a clear, reload or restart
      // never binds what this server's store holds for it. Marked before
      // the commit, so no load or settle in between binds this run's own
      // tables from the store.
      if (orchestrated && versionId !== undefined) {
         await environment.markVersionHostOwned(packageName, versionId);
      }
      state.commitSent = true;
      const served = await this.collaborators.commitManifest(
         id,
         committedEntries,
         failures,
         {
            // Recorded before any is dropped, so a crash between this
            // commit and the drops leaves them for the next run to finish.
            ...(renamed.length > 0 ? { [RENAMED_TABLES_KEY]: renamed } : {}),
            forceRefresh: opts.forceRefresh,
            sourceNames: opts.sourceNames ?? null,
            mode,
            trigger: opts.trigger,
            sourcesBuilt,
            sourcesReused,
            ...(sourcesRefused > 0 ? { sourcesRefused } : {}),
            // Auto-run's refusals, plus instructed refusals `failures` does
            // not report (beside a table an eligible sibling built, or
            // another source's failure on their address).
            ...(Object.keys(derivedRefused).length +
               Object.keys(refusedInstructed).length >
            0
               ? {
                    refusedSources: {
                       ...derivedRefused,
                       ...refusedInstructed,
                    },
                 }
               : {}),
            durationMs,
            // The inline uniqueness checks: the passes the next run may
            // rely on, and whether each ran or was skipped.
            ...(uniquenessChecks
               ? { [INLINE_UNIQUENESS_KEY]: uniquenessChecks }
               : {}),
            ...target.omitted,
            ...(orchestrated
               ? {}
               : ownersToRecord(target, derived, Object.keys(entries))),
            // The host's epoch, echoed again for the same reason.
            ...(runFence() !== undefined ? { [FENCE_KEY]: runFence() } : {}),
            // commitManifest replaces the metadata, so the version is set again.
            ...(versionId !== undefined
               ? {
                    versionId,
                    scope: pkg.getPackageMetadata().scope ?? "package",
                 }
               : {}),
         },
         // Auto-run owns distribution, and loads the manifest into its own
         // package before the run reports MANIFEST_FILE_READY, so "done"
         // means served. Orchestrated leaves it to the caller
         // (manifestLocation). Other loaded versions are rebound after,
         // below: they read the run from the store, which counts it only
         // once it is MANIFEST_FILE_READY.
         orchestrated
            ? undefined
            : (finish) =>
                 this.collaborators.autoLoadManifest(
                    environment,
                    packageName,
                    committedEntries,
                    versionId,
                    // A stop that landed during the load did not cut it
                    // short; the run says so.
                    (served) =>
                       finish(
                          signal.aborted
                             ? {
                                  ...served,
                                  metadata: {
                                     ...served.metadata,
                                     stopIgnored: true,
                                  },
                               }
                             : served,
                       ),
                 ),
         undefined,
         this.latestCommitGuard(run, target, state),
      );
      return { served, failures, sourcesFailed };
   }

   /**
    * For a `scope: package` version's auto-run, the condition its commit's
    * final write lands under: the package's `latest` is still the run's
    * version (or unset), read in the same statement as the write, so no
    * move of `latest` lands between the two. Once `latest` has moved off it,
    * the run's tables are no longer its to serve, so it settles CANCELLED
    * instead, as a move's stop says (abortNonLatestPackageBuilds), however
    * late that stop reached it. A stop for any other reason does not cut a
    * commit short.
    */
   private latestCommitGuard(
      run: RunScope,
      target: RunTarget,
      state: RunState,
   ): { version: string; moved: () => Promise<never> } | undefined {
      const { id, environmentName, packageName, orchestrated } = run;
      const { versionId, pkg } = target;
      if (
         orchestrated ||
         versionId === undefined ||
         (pkg.getPackageMetadata().scope ?? "package") !== "package"
      ) {
         return undefined;
      }
      return {
         version: versionId,
         moved: async () => {
            logger.info(
               "Not committing a build of a version that is no longer latest: latest moved while it was committing",
               { environmentName, packageName, runId: id, versionId },
            );
            state.latestMovedAtCommit = true;
            // Settled CANCELLED, as a stop is, whether or not the move's
            // stop has reached the run yet.
            await this.lifecycle.cancel(id);
            throw new BuildCancelledError();
         },
      };
   }

   /**
    * After the commit: rebind the loaded copies of the package, reclaim the
    * tables readable names replaced and the extract generations this run
    * superseded, count what was carried forward, and record how the run
    * ended.
    */
   private async finishCommittedRun(
      run: RunScope,
      target: RunTarget,
      derived: RunInstructions,
      committed: CommittedRun,
      state: RunState,
   ): Promise<void> {
      const { telemetry, id, environmentName, packageName, orchestrated } = run;
      const { versionId, pkg, reader, compiled } = target;
      const { carried, renamed } = derived;
      const { served, failures, sourcesFailed } = committed;
      // Whether every loaded copy of the package now reads this run: its
      // own load, then the other versions' rebinds below.
      let bound = !orchestrated && served?.autoLoad === "loaded";
      if (
         !orchestrated &&
         versionId !== undefined &&
         rebindsOwnVersionAfter(served)
      ) {
         await this.committer.rebindOwnVersionIfMoved(
            environmentName,
            packageName,
            versionId,
         );
      }
      if (state.markedShared && versionId !== undefined) {
         // Every other loaded version is rebound to this run too: each
         // binds only what its own definition built, and serves live what
         // this run rebuilt from a different one.
         bound =
            (await this.committer.rebindLoadedVersions(
               environmentName,
               packageName,
               versionId,
            )) && bound;
      }
      // Once nothing loaded reads them, the tables readable names replaced
      // (this run's, and any an earlier run could not finish). Only after
      // this run's own load took, and, before any drop, once every loaded
      // copy of the package has rebound from the store: one that did not
      // (a version an earlier run's failed load left on the old table)
      // still reads it.
      // Unbound, nothing is dropped, but the tables it keeps are still
      // listed (Reclaimer.reclaimRenamedTables).
      if (!orchestrated) {
         if (!bound && renamed.length > 0) {
            logger.warn(
               "Keeping the tables readable names replaced: the package did not bind to this run",
               { packageName, tables: renamed.map((t) => t.previousName) },
            );
         }
         const kept = await this.reclaimer.reclaimRenamedTables(
            environmentName,
            packageName,
            id,
            reader,
            bound
               ? () =>
                    this.committer.rebindLoadedVersions(
                       environmentName,
                       packageName,
                    )
               : async () => false,
         );
         if (kept !== undefined) pkg.setKeptTables?.(kept);
         // The copies a crashed build left under another address of a table
         // this run committed (the address flip's leftovers), once nothing
         // holds them (Reclaimer.reclaimAddressLeftovers;
         // deprecation:address-leftover-sweep).
         await this.reclaimer.reclaimAddressLeftovers(
            environmentName,
            packageName,
            id,
            reader,
         );
         // The extract generations this run superseded on its serving line:
         // all but the one bound now and the one before it, once nothing
         // else names them (Reclaimer.reclaimSupersededGenerations). A line
         // the package did not bind is only reported.
         await this.reclaimer.reclaimSupersededGenerations(
            environmentName,
            packageName,
            id,
            reader,
            bound,
         );
         // A version reclaim that kept tables a loaded copy was bound to is
         // tried again, now that the package's copies have rebound. Off the
         // run's path.
         locks.detach(() =>
            trackBackgroundWork(() =>
               this.reclaimer.retryVetoedReclaims(environmentName, packageName),
            ),
         );
      }

      // Carried forward, so never in the build loop: counted once the run
      // has committed them. A host's reference to an address this run
      // rebuilt was counted as built.
      const kindByAddress = buildKindsByAddress(
         compiled,
         pkg.getBuildPlan({ mechanism: "stored" }),
      );
      for (const [address, entry] of Object.entries(carried)) {
         if (failures[address] || telemetry.builtAddresses.has(address)) {
            continue;
         }
         reportSourceReused(
            kindByAddress.get(address) ??
               (isRollupOrigin(entry.origin) ? "rollup" : "persist"),
            "database",
         );
      }
      // A run that lost sources is partial: its manifest is missing tables a
      // consumer expected. An auto-run refusal is not a loss: it is a property
      // of the model, and counting it would make every run partial.
      const partial = sourcesFailed > 0;
      telemetry.finished(partial ? "partial" : "success");
   }

   // ==================== UNIQUENESS PASSES ====================

   /**
    * The inline uniqueness passes an auto-run may rely on: those the run
    * before it recorded, and only when that run is the one every other run of
    * the package (any version, any status) had finished before it started.
    * Then no Publisher run wrote a table between that run's checks and this
    * run, so a joined table it holds unchanged is the table its check passed
    * over. An orchestrated run before, or any doubt (a run still active, one
    * that overlapped, an unreadable listing), relies on nothing.
    */
   private async priorUniquenessMetadata(
      environmentId: string,
      packageName: string,
      excludeId: string,
   ): Promise<Record<string, unknown> | undefined> {
      // Read right before the build, never from the run's start: a run
      // created during the claim and rebind must make this one rely on
      // nothing.
      let runs: Materialization[];
      try {
         runs = (
            (await readRunHistory(
               this.repository,
               environmentId,
               packageName,
            )) ?? []
         ).filter((m) => m.id !== excludeId);
      } catch (err) {
         logger.warn(
            "Could not list earlier runs; every inline uniqueness check runs",
            { packageName, code: errorCodeOf(err) },
         );
         return undefined;
      }
      return uncontestedAutoRun(runs)?.metadata ?? undefined;
   }

   /**
    * Drop the inline uniqueness passes every other run of the package records
    * (see {@link withoutUniquenessPasses}), so the next auto-run checks again
    * rather than rely on a pass whose run a deletion made look newest.
    *
    * Under the package's table lock, the one every other writer of another
    * run's metadata holds (TableClaims: claimTables, markSuperseded,
    * markTablesGone, recordTargets): each run's metadata is written back
    * whole, so a read made outside it could undo a superseded mark written
    * between the read and the write, and the next load would bind a table
    * rebuilt from another definition. The settle writer (RunLifecycle)
    * stays outside it: it merges into the settling run's own record, which
    * is active, and an active run's passes are never relied on, so an
    * active run is left alone. Called with that lock held.
    */
   private async forgetUniquenessPassesLocked(
      environmentId: string,
      packageName: string,
      deletedId: string,
   ): Promise<void> {
      // Read fresh, under the lock: each run's metadata is written back
      // whole, so an older copy would undo what another run wrote since.
      const runs =
         (await readRunHistory(this.repository, environmentId, packageName)) ??
         [];
      for (const run of runs) {
         if (run.id === deletedId) continue;
         // An active run's passes are never relied on, and it writes its own
         // record without this lock (TableClaims.recordReseed): rewritten
         // whole from this read, it could lose what that write records.
         if (isActiveRun(run.status)) continue;
         const metadata = withoutUniquenessPasses(run.metadata);
         if (metadata) {
            await this.repository.updateMaterialization(run.id, { metadata });
         }
      }
   }

   // ==================== CANCELLATION ====================

   /**
    * Once `latest` has moved to `latest` (SD-F9(ii)):
    * stop every active auto-run of the package's shared tables
    * (`scope: package`) built for a version other than `latest`. Under
    * `scope: package` only `latest` builds the shared tables (a run of
    * another version is refused `VERSION_NOT_LATEST` at its start), so a
    * build that started for the old latest, or for any version while the
    * package had no `latest`, would write tables the new `latest` serves.
    * A signal only: it does not wait for the runs to settle, so a caller
    * holding the package's or the version's lock may send it. Orchestrated
    * runs, and `scope: version` runs, which build their own version's
    * tables, are left. Never throws.
    */
   async abortNonLatestPackageBuilds(
      environmentName: string,
      packageName: string,
      latest: string,
   ): Promise<void> {
      if (simulationActive()) return;
      try {
         const environmentId = await resolveEnvironmentId(
            this.repository,
            environmentName,
         );
         const runs =
            (await readRunHistory(
               this.repository,
               environmentId,
               packageName,
            )) ?? [];
         for (const m of runs) {
            if (
               !isActiveRun(m.status) ||
               m.mode !== "auto" ||
               m.version === null ||
               m.version === latest ||
               isVersionOwnedRun(m)
            ) {
               continue;
            }
            logger.info(
               "Stopping a build of a version that is not latest: latest moved, and only latest builds the package's shared tables",
               {
                  environmentName,
                  packageName,
                  runId: m.id,
                  versionId: m.version,
                  latest,
               },
            );
            await this.lifecycle.cancel(m.id);
         }
      } catch (error) {
         logger.warn(
            "Could not stop the builds of versions that are no longer latest",
            {
               environmentName,
               packageName,
               latest,
               code: errorCodeOf(error),
            },
         );
      }
   }

   /**
    * Abort every run of a package running in this process, and every create
    * of one whose run has not started, for a package being deleted or
    * unloaded: the abort lands before this returns, so call
    * it before the package goes. Resolves once those runs have settled
    * (CANCELLED unless one finished first), or after `settleWithinMs`.
    */
   abortPackageRuns(
      environmentName: string,
      packageName: string,
      settleWithinMs = PACKAGE_RUNS_SETTLE_MS,
   ): Promise<void> {
      return this.lifecycle.abortPackageRuns(
         environmentName,
         packageName,
         settleWithinMs,
      );
   }

   /**
    * What the server's shutdown does with the runs in this process before
    * the store closes: wait up to `drainMs` for them to finish, then abort
    * the rest and wait up to `cancelMs` for them to unwind, each recording
    * FAILED as interrupted (RunLifecycle.stopForShutdown).
    */
   stopRunsForShutdown(options: {
      drainMs: number;
      cancelMs: number;
   }): Promise<void> {
      this.resumer.stop();
      return this.lifecycle.stopForShutdown(options);
   }

   /** Turn resume on boot on or off (`materialization.resumeOnBoot`). */
   configureResume(config: ResumeConfig): void {
      this.resumer.configure(config);
   }

   /** Cancel a non-terminal materialization. */
   async stopMaterialization(
      environmentName: string,
      packageName: string,
      id: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<Materialization> {
      // No run starts under simulation, so a run to stop was left by an
      // earlier server, and stopping it writes CANCELLED to its record.
      refuseUnderSimulation("stopping a materialization");
      const m = await this.getMaterialization(
         environmentName,
         packageName,
         id,
         versionId,
      );

      if (!isActiveRun(m.status)) {
         throw new InvalidStateTransitionError(
            `Materialization ${id} is ${m.status}, cannot stop`,
         );
      }
      // Undefined when the run was aborted in this process: it records
      // CANCELLED itself as it unwinds.
      return (await this.lifecycle.cancel(id)) ?? m;
   }

   /**
    * Delete a terminal materialization record; an active run must be stopped
    * first. Record-only: it never drops a table. Physical-table GC is the
    * caller's, through the connection.
    */
   async deleteMaterialization(
      environmentName: string,
      packageName: string,
      id: string,
      options: { versionId?: VersionRef } = {},
   ): Promise<void> {
      // The delete rebinds the loaded versions from the run store.
      refuseUnderSimulation("deleting a materialization");
      const m = await this.getMaterialization(
         environmentName,
         packageName,
         id,
         options.versionId,
      );

      if (isActiveRun(m.status)) {
         throw new InvalidStateTransitionError(
            `Cannot delete materialization ${id} while it is ${m.status}`,
         );
      }

      // Under the lock a reclaim of the run's serving line decides under
      // (Reclaimer.reclaimSupersededGenerations): a delete that landed
      // between its decision and its drops would make the run before this
      // one the newest, and drop the generation it keeps for a rollback.
      // So a rollback deeper than one generation, a delete after a delete,
      // always finds what the reclaim it follows decided to keep.
      const environment = await this.host.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      await this.withRunLock(
         environment,
         m.environmentId,
         packageName,
         m.version ?? undefined,
         async () => {
            // The record is part of what proves a recorded uniqueness pass
            // still holds: once it goes, an older run's pass could read as
            // the newest over a table this run rewrote. Forgotten first, so
            // a failure leaves the record (and the proof) in place. A
            // version's run lock holds the table lock already.
            const forget = () =>
               this.forgetUniquenessPassesLocked(
                  m.environmentId,
                  packageName,
                  id,
               );
            if (m.version != null && environment.getVersionService()) {
               await forget();
            } else {
               await this.claims.withTableLock(
                  m.environmentId,
                  packageName,
                  forget,
               );
            }
            await this.repository.deleteMaterialization(id);
         },
      );

      // The deleted run may have been the one serving;
      // routing has no run-time fallback, so rebind to the next-latest
      // generation, or clear to serve live.
      // (Best-effort: a failure leaves the bindings for a later reload or build.)
      await this.committer.rebindLoadedVersions(environmentName, packageName);
   }

   /**
    * Drop one database-tier table a materialization of the package built on
    * `connectionName`, at a caller's request (`drop-materialized-table`),
    * when Publisher can prove it is the package's and that nothing uses it
    * (Reclaimer.dropConnectionTable). "absent" when the table is already
    * gone and a run record of the package still names it there.
    *
    * Resolved here, before any lock ({@link resolveDrop}), then the table
    * name (400 unless every dialect parses it and the connection's quotes
    * it), the package (which may load it) and the connection it reaches by
    * that name (404 otherwise).
    */
   async dropMaterializedTable(
      environmentName: string,
      packageName: string,
      connectionName: string,
      tableName: string,
      options: { materializationId?: string; versionId?: VersionRef } = {},
   ): Promise<"dropped" | "absent"> {
      const { environment, versionId, request } = await this.resolveDrop(
         environmentName,
         packageName,
         options,
      );
      if (!isUsableTableName(tableName)) {
         throw new InvalidArgumentError(
            `tableName '${tableName}' must be a table path with no empty part, no backslash or control character, and only whole quoted parts`,
         );
      }
      const pkg = await environment.getPackage(
         parsePackageName(packageName),
         false,
         { versionId },
      );
      let connection: Awaited<ReturnType<typeof pkg.getMalloyConnection>>;
      try {
         connection = await pkg.getMalloyConnection(connectionName);
      } catch (error) {
         if (error instanceof UnconfiguredConnectionError) {
            throw new ConnectionNotFoundError(
               `Package ${packageName} reaches no connection ${connectionName}`,
            );
         }
         throw databaseAccessFailure(error) ?? error;
      }
      try {
         TablePath.renderManifest(tableName, connection.dialectName);
      } catch (error) {
         if (error instanceof UnquotableIdentifierError) {
            throw new InvalidArgumentError(error.message);
         }
         throw error;
      }
      return this.reclaimer.dropConnectionTable({
         ...request,
         environmentName,
         connectionName,
         connection,
         physicalTableName: tableName,
      });
   }

   /**
    * Drop one table a run of the package built in storage destination
    * `destinationName` (`drop-storage-materialized-table`), when the
    * package's run records and this server's loaded copies prove it is the
    * package's and unused (Reclaimer.dropDestinationTable). Resolved here,
    * before any lock ({@link resolveDrop}), then the table name (400 unless
    * a bare identifier) and the destination (404 unless configured).
    */
   async dropStorageMaterializedTable(
      environmentName: string,
      packageName: string,
      destinationName: string,
      tableName: string,
      options: { materializationId?: string; versionId?: VersionRef } = {},
   ): Promise<"dropped" | "absent"> {
      const { environment, request } = await this.resolveDrop(
         environmentName,
         packageName,
         options,
      );
      if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(tableName)) {
         throw new InvalidArgumentError(
            `tableName '${tableName}' must be a bare table name, as the run's manifest records it (physicalTableName)`,
         );
      }
      try {
         environment.getStorageDestination(destinationName);
      } catch {
         throw new ConnectionNotFoundError(
            `Environment ${environmentName} has no storage destination ${destinationName}`,
         );
      }
      return this.reclaimer.dropDestinationTable({
         ...request,
         destinationName,
         physicalTableName: tableName,
      });
   }

   /**
    * What both caller drops resolve before any lock: the environment, the
    * version (404 unknown, 410 archived) and the run `materializationId`
    * names (404 unless it is the package's).
    */
   private async resolveDrop(
      environmentName: string,
      packageName: string,
      options: { materializationId?: string; versionId?: VersionRef },
   ) {
      refuseUnderSimulation("dropping a materialized table");
      const versionId = options.versionId ?? VersionRef.LATEST;
      const environmentId = await this.resolveEnvironmentId(environmentName);
      const environment = await this.host.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      await this.resolveRunVersion(environmentName, packageName, versionId);
      if (options.materializationId !== undefined) {
         await this.getMaterialization(
            environmentName,
            packageName,
            options.materializationId,
            versionId,
         );
      }
      return {
         environment,
         versionId,
         request: {
            environment,
            environmentId,
            packageName,
            ...(options.materializationId !== undefined
               ? { materializationId: options.materializationId }
               : {}),
         },
      };
   }

   private resolveEnvironmentId(environmentName: string): Promise<string> {
      return resolveEnvironmentId(this.repository, environmentName);
   }
}

/**
 * The tables `pkg` names incompatible with their contracts, which a run
 * rebuilds in full rather than carry. A host object without the method (one
 * built against older types, or plain JS) has every table in `prior`
 * rebuilt: what it cannot say is never carried.
 */
export function incompatibleTablesOf(
   pkg: MaterializationPackage,
   prior: Readonly<Record<string, ManifestEntry>> | undefined,
): ReadonlySet<string> {
   return typeof (pkg as Partial<MaterializationPackage>).incompatibleTables ===
      "function"
      ? pkg.incompatibleTables(prior)
      : new Set(Object.keys(prior ?? {}));
}

/**
 * A standalone run's `sourceNames` as its one build plan names them: each a
 * planned or refused entry of it, a stored source's or an extract's query
 * alike, or a persisted view's or query's name as its author wrote it
 * (`r2 -> v`, `mq`; `authorName`), which is read as its build source's name.
 * Refuses (400) any name the package does not declare. Not checked while the
 * plan is unavailable, which the run reports itself, or when it lists
 * nothing.
 */
function declaredSourceNames(
   sourceNames: readonly string[],
   plan: BuildPlan | null,
   packageName: string,
): string[] {
   // By what the plan lists, as before it could be marked: a plan that
   // leaves out the package's extracts names none of them.
   if (!plan || !listsAnyTable(plan)) return [...sourceNames];
   /** Each name a caller may write, to the name the run builds by. */
   const named = new Map<string, string>();
   for (const s of Object.values(plan.sources ?? {})) {
      named.set(s.name, s.name);
      if (s.authorName !== undefined) named.set(s.authorName, s.name);
   }
   for (const s of Object.values(plan.refusedSources ?? {})) {
      named.set(s.name, s.name);
      const author = authorNameOfBuildSource(s.name);
      if (author !== undefined && !named.has(author)) named.set(author, s.name);
   }
   const unknown = [...new Set(sourceNames)].filter((n) => !named.has(n));
   if (unknown.length > 0) {
      throw new BadRequestError(
         `sourceNames names ${unknown.length === 1 ? "a source" : "sources"} package ${packageName} does not declare: ${unknown.map((n) => `"${n}"`).join(", ")}. Name a persist, #(materialize) or rollup source of its build plan, a persisted view or query as its author wrote it, or an extract's query.`,
      );
   }
   return [...new Set(sourceNames.map((n) => named.get(n)!))];
}

/**
 * The author's name of a persisted view's or query's generated build source
 * (`tq__v1__view` → `tq -> v1`, `q1__query` → `q1`), as `authorName` names
 * it; undefined for any other name.
 */
function authorNameOfBuildSource(name: string): string | undefined {
   const result = resultOfBuildName(name);
   if (result?.leg === "view") {
      return `${result.sourceName} -> ${result.viewName}`;
   }
   return result?.queryName;
}

/** Of the plan's refusals, those a run of `sourceNames` (absent: every source) is of. */
function planRefusalsOf(
   refusals: Readonly<Record<string, RefusedSource>>,
   sourceNames: readonly string[] | undefined,
): Record<string, RefusedSource> {
   return Object.fromEntries(
      Object.entries(refusals).filter(
         ([, { name }]) => !sourceNames || sourceNames.includes(name),
      ),
   );
}

/**
 * Of `prior` (the most recent manifest's entries), those a run of named
 * sources leaves as they are: not carried or rebuilt by its instructions,
 * not an extract it builds, and still at an address the package plans (a
 * source of its build plan that the plan does not refuse, or any extract
 * it declares), so nothing it no longer declares, and no build-plan source
 * it now refuses, is carried.
 *
 * An extract the extract plan refuses IS carried, deliberately. One held
 * past an origin-state finding (docs/extracts.md, "Findings") keeps
 * serving its bound generation only while the manifest names it; when its
 * column prediction refused it (`PlannedExtract.refusal`) no run builds
 * it, so this prior entry is what keeps it bound once the run commits.
 * Dropping refused extracts here would refuse it, as a run of every source
 * does.
 */
function untouchedEntries(
   prior: Readonly<Record<string, ManifestEntry>>,
   carried: Readonly<Record<string, ManifestEntry>>,
   instructions: readonly BuildInstruction[],
   extracts: readonly ExtractBuildOrder[],
   target: RunTarget,
): Record<string, ManifestEntry> {
   const touched = new Set<string>([
      ...Object.keys(carried),
      ...instructions.map((i) => i.sourceEntityId),
      ...extracts.map((e) => e.planned.sourceEntityId),
   ]);
   // A source the plan holds but also refuses (a rollup refused for its
   // gate stays in `sources`): a full run would not carry its table, so
   // neither does this.
   // Stored entries here, every extract below: a refused extract's
   // refusal names no address.
   const plan = target.pkg.getBuildPlan({ mechanism: "stored" });
   const refused = plan?.refusedSources ?? {};
   const planned = new Set<string>([
      ...Object.entries(plan?.sources ?? {})
         .filter(([sourceID]) => !(sourceID in refused))
         .map(([, s]) => s.sourceEntityId),
      // Every extract, refused ones too: a held extract's entry is carried.
      ...(target.pkg.getExtractPlan?.() ?? []).map((e) => e.sourceEntityId),
   ]);
   return Object.fromEntries(
      Object.entries(prior).filter(
         ([address]) => !touched.has(address) && planned.has(address),
      ),
   );
}

/**
 * Each bound `mergeKeyNotUnique` with the run that advanced the build it is
 * of, read off the same bound snapshot (IncrementalRunContext,
 * `priorMergeKeysNotUnique`).
 */
function priorMergeKeysOf(
   findings: ReadonlyMap<string, MergeKeyNotUnique> | undefined,
   entries: ReadonlyMap<string, Pick<ManifestEntry, "ledger">> | undefined,
): Map<string, { finding: MergeKeyNotUnique; advancedBy?: string }> {
   const out = new Map<
      string,
      { finding: MergeKeyNotUnique; advancedBy?: string }
   >();
   for (const [id, finding] of findings ?? []) {
      const advancedBy = entries?.get(id)?.ledger?.advancedBy;
      out.set(id, { finding, ...(advancedBy ? { advancedBy } : {}) });
   }
   return out;
}

/**
 * Hand an incremental run what the package binds now, and where it notes
 * its checks: what earlier deltas found missing (a delta or skip carries it
 * until a rebuild), each bound entry's build, each repeated merge key with
 * the build it is of (from this one snapshot: `boundEntries` is later
 * merged with newer store entries) and, when the caller echoed no ledger,
 * which build of its parent's table each incremental extension last read
 * (an echoed entry carries it, incremental_build.ts). A host's run that
 * echoed no ledger reads its boundaries off what the host bound
 * (`boundLedger`); a standalone run reads them later, off the store
 * (deriveRunInstructions).
 */
function withBoundTables(
   incremental: IncrementalRunContext,
   pkg: Pick<MaterializationPackage, "boundTables" | "noteIncrementalCheck">,
   run: {
      echoed: boolean;
      orchestrated: boolean;
      referenceManifest?: ManifestReference[];
   },
): void {
   const bound = pkg.boundTables?.();
   if (run.orchestrated && run.referenceManifest) {
      // A moved reference (its builtAddress not its key) proves no build
      // at its key: its generation counts at another address.
      incremental.referenceEntries = incrementalEntriesOf(
         run.referenceManifest.map((ref) => [
            ref.sourceEntityId,
            {
               ...(ref.ledger ? { ledger: ref.ledger } : {}),
               ...(ref.builtAt ? { builtAt: ref.builtAt } : {}),
               ...(ref.generation !== undefined
                  ? { generation: ref.generation }
                  : {}),
               ...(typeof ref.builtAddress === "string"
                  ? { builtAddress: ref.builtAddress }
                  : {}),
            },
         ]),
      );
   }
   incremental.priorLateRows = bound?.boundLateRows();
   incremental.noteIncrementalCheck = (sourceEntityId, finding) =>
      pkg.noteIncrementalCheck?.(sourceEntityId, finding);
   incremental.boundEntries = bound?.boundIncrementalEntries();
   incremental.priorMergeKeysNotUnique = priorMergeKeysOf(
      bound?.boundMergeKeysNotUnique(),
      incremental.boundEntries,
   );
   if (!run.echoed) incremental.boundParentReads = bound?.boundParentReads();
   if (!run.echoed && run.orchestrated && incremental.boundEntries) {
      incremental.boundLedger = indexBoundLedger(
         incremental.boundEntries.values(),
      );
   }
}

/**
 * The upstream types the run's incremental refreshes compare and record
 * ({@link IncrementalRunContext.upstreamTypes}); undefined for a package
 * that reads none.
 */
function upstreamTypesOf(
   compiled: Pick<RunPlan, "addressReads">,
   pkg: Pick<MaterializationPackage, "readLiveUpstreamTypes">,
): IncrementalRunContext["upstreamTypes"] {
   if (!pkg.readLiveUpstreamTypes) return undefined;
   const plannedOf = (sourceID: string) => {
      const planned = compiled.addressReads?.[sourceID];
      // A planned table with an address has them: the address folds them.
      if (!planned) {
         throw new Error(
            `What the build of ${sourceID} reads was not recorded`,
         );
      }
      return planned;
   };
   return {
      live: async (sourceID) => pkg.readLiveUpstreamTypes!(plannedOf(sourceID)),
      ofEntry: (sourceID, schemas) =>
         typesOfEntry(plannedOf(sourceID), schemas),
   };
}

/**
 * Log each ledger entry validateInstructions dropped as stale, and return
 * those whose source then seeds, as the run reads a dropped entry.
 */
function droppedStaleEntries(
   stale: readonly StaleLedgerEntry[],
   context: { environmentName: string; packageName: string },
): MalformedLedgerEntry[] {
   const reseeding: MalformedLedgerEntry[] = [];
   for (const { entry, defect, reseeds } of stale) {
      logger.warn(
         reseeds
            ? "Dropped a stale buildInstructions.ledger entry; its source seeds"
            : "Dropped a stale buildInstructions.ledger entry",
         {
            ...context,
            table: entry.physicalTableName,
            connectionName: entry.connectionName,
            defect,
         },
      );
      if (reseeds) reseeding.push({ ...reseeds, defect });
   }
   return reseeding;
}
