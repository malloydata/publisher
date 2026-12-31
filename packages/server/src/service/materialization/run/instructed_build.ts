// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One instructed run's build loop ({@link InstructedBuild}), shared by the
 * auto-run and orchestrated runs: it walks the instructions in dependency
 * order, gates each source, hands it to its tier through the source build,
 * runs the key checks over each written table, and records each source's
 * outcome on the {@link InstructedRun}. Called by the materialization service;
 * {@link tableSiteContext} is also read by the service and the reclaimer.
 *
 * Effects: warehouse SQL through the tier adapter, the key checks and the
 * table marks; build telemetry and logs. It never commits a run manifest; the
 * committer does.
 */

import { STORED_ADDRESS_SCHEME } from "../../address/stored_address";
import type { BuildStamp } from "./table_mark_sql";
import type { TargetCheckpoint } from "./target_checkpoints";
import { isGeneration } from "../domain/generation";
import { parseSourceID } from "../../core/source_identity";
import { rollupLabel } from "../domain/rollup_measures";
import { tableNamesFoldCase } from "../domain/storage_table_path";
import { errorCodeOf } from "../../../error_code";
import {
   type ColumnContract,
   type ContractKeyCheck,
   contractKeyName,
   parseContract,
} from "../domain/column_contract";
import { packageRelativeSourceID } from "../text/read_text";
import { assertPairLeafKeysPassed, pairLeafReliance } from "./pair_leaf_gate";
import {
   instructedTable,
   placedLeafKey,
   tableKey,
} from "../domain/physical_table";
import { BuildCancelledError } from "../domain/build_cancelled";
import {
   builtByAll,
   storedKey,
   walkBuildGraph,
   type MechanismBuilder,
   type WalkNode,
} from "./run_walk";
import { keyCheckCompilerKey } from "../domain/key_check";
import {
   assertInlinedJoinsUnique,
   pairLeafKeyChecksOf,
   runGrainJoinKeyCheck,
   tableIdentityKey,
   keyCollationReader,
   InlinedJoinNotUniqueError,
   type StoredJoin,
   type UniquenessLedger,
} from "./inline_uniqueness";
import { movedSinceBuild } from "./database_column_read";
import { assertManagedWriteResolvable } from "./managed_build";
import type { ParentKeyCheck } from "../domain/table_plans";
import {
   rollupKeyCheckOf,
   overStoredSource,
   rollupKeyChecksRun,
   rollupStoredBaseIDs,
} from "./rollup_key_checks";
import type { InlineUniquenessCheck } from "../domain/table_plans";
import { pairLeafContractKeys } from "../domain/table_plans";
import {
   assertKeyable,
   assertNoUnboundParameter,
   assertPlacementNamed,
   assertTierEligible,
   buildSQLOf,
   plannedAddressOf,
   upstreamSchemasOfSource,
   type RunPlan,
   tierGateInputs,
} from "./run_plan";
import type {
   Connection as MalloyConnection,
   PersistSource,
} from "@malloydata/malloy";
import {
   BuildRunFailedError,
   combineRetryable,
   withFailedRunManifest,
} from "./build_failure_class";
import { Manifest } from "@malloydata/malloy";
import {
   BadRequestError,
   ChainedUpstreamMissingError,
   DefinitionChangedError,
   MaterializationEligibilityError,
   SchemaIncompatibleError,
} from "../../../errors";
import { logger } from "../../../logger";
import { recordKeyCheck, recordManifestBindDegraded } from "./run_telemetry";
import type { KeyCheckKind } from "../../../materialization_metrics";
import { withSpan } from "../../../telemetry";
import { errMessage } from "../../../utils";
import { TablePath, UnquotableIdentifierError } from "../../core/quoting";
import { targetTagOf } from "../../connections/connection_type";
import { DatabaseTier } from "./database_build_strategy";
import { ALREADY_BUILT, alreadyBuilt } from "./already_built";
import { generationPastResumed, keptByResume, RESUMED } from "./run_resume";
import {
   edgesBySourceID,
   materializePlansOf,
   sourcesInDependencyOrder,
} from "../domain/compiled_build_plan";
import {
   BuildInstruction,
   ManifestEntry,
   RefusedSource,
   SourceFailure,
   type SourceFailureCode,
   entryDestination,
} from "../domain/types";
import { sourceIncrementalRefresh } from "./incremental_build";
import {
   assertNoTableCollisions,
   indexInstructions,
   recordInstructedBuildFailure,
   resolveInstruction,
   type DatabaseRefusal,
   type InstructedBuildOptions,
   type InstructedRun,
   type PendingRefusal,
   type ResolvedInstruction,
} from "./materialization_instructed_run";
import { pastDeclaredWindow } from "./freshness_stamp";
import { carriedEntrySchemas } from "./database_schema_capture";
import {
   allSourcesRefusedError,
   refusalRecord,
} from "./materialization_instructed_run";
import {
   chainedPlanFacts,
   HostSuppliedWrongTierError,
   refuseUnprovenUpstreams,
} from "./build_upstreams";
import {
   pinBuild,
   resolveUpstream,
   unusableEntryDetail,
} from "../domain/build_resolution";
import { selfAssignTableName } from "./build_table_names";
import { statementRunOptions } from "./build_query_tag";
import { packageOwner, stampSecondsNow } from "./table_mark_sql";
import { plannedModelDefOf, sourceDefOf } from "../../model/ir/compiled_model";
import { atTableSite, type TableSiteContext } from "./table_site";
import {
   LockOrderError,
   withOwnedNameLock,
   assertTableOwnable,
   hasAuthorTableName,
   markOwnedTable,
   packageRecordsName,
   TableOwnershipError,
   type OwnedTableTarget,
} from "./table_ownership";
import {
   noteUntypedReference,
   persistedReach,
   type SourceBuildOptions,
} from "./source_build";
import type { KeyCheckRecord } from "./tier";
import {
   buildKindOf,
   reportSourceBuilt,
   reportSourceReused,
   reportSourceFailed,
   reportSourceRefused,
} from "./run_telemetry";

/** The tier a key check runs through, where its table lives. */
const DATABASE = new DatabaseTier();

/**
 * The key checks every build runs over a table once it is written, a host's
 * included: a rollup's key and its query sources' keys. None fails the
 * build. What each found goes in the
 * table's contract (`ColumnContract.keys`, returned here), the one store of
 * key verdicts a bind reads; a pair table's leaf checks are already in it
 * (`withLeafKeys`).
 */
async function checkBuiltKeys(
   run: InstructedRun,
   persistSource: PersistSource,
   graphConnectionName: string,
   connection: MalloyConnection,
   entry: ManifestEntry,
): Promise<Record<string, ContractKeyCheck>> {
   const { compiled } = run;
   const relative = relativeSourceIDOf(run);
   const keys = await checkRollupKeys(
      compiled,
      persistSource,
      entry,
      connection,
      graphConnectionName,
      relative,
   );
   return keys;
}

/**
 * A sourceID with its file made relative to the run's package, as a contract
 * key names a checked source (`contractKeyName`); undefined when the run
 * knows no package path, so no such key is recorded.
 */
function relativeSourceIDOf(
   run: InstructedRun,
): ((sourceID: string) => string) | undefined {
   const packagePath = run.environment.getPackagePath?.();
   return packagePath === undefined
      ? undefined
      : (sourceID) => packageRelativeSourceID(packagePath, sourceID);
}

/** `entry` with `keys` added to its contract's `keys`. */
function withContractKeys(
   entry: ManifestEntry,
   keys: Record<string, ContractKeyCheck>,
): ManifestEntry {
   const contract = parseContract(entry.contract);
   if (!contract || Object.keys(keys).length === 0) return entry;
   return entryWithKeys(entry, contract, keys);
}

/** `entry` with its parsed `contract`, `keys` merged over the ones it records. */
function entryWithKeys(
   entry: ManifestEntry,
   contract: ColumnContract,
   keys: Record<string, ContractKeyCheck>,
): ManifestEntry {
   return {
      ...entry,
      contract: { ...contract, keys: { ...(contract.keys ?? {}), ...keys } },
   };
}

/** What an instructed source's gates hand its build. */
interface GatedSource {
   instruction: BuildInstruction;
   orchestrated: boolean;
   /** The source's CONTENT address, which keys the manifest. */
   sourceEntityId: string;
   /** The physical table it writes ({@link tableKey}). */
   target: string;
}

/**
 * The database table a build wrote, for its ownership mark: undefined for a
 * run that names no package to mark it as.
 */
function builtDatabaseTarget(
   run: InstructedRun,
   built: ManifestEntry,
): OwnedTableTarget | undefined {
   if (!built.connectionName) return undefined;
   if (!runPackageOf(run)) return undefined;
   return {
      physicalTableName: built.physicalTableName,
      connectionName: built.connectionName,
   };
}

/** Mark a table a build wrote as this package's; best-effort. */
async function markBuiltOwnedTable(
   run: InstructedRun,
   persistSource: PersistSource,
   ownedTarget: OwnedTableTarget,
   connection: MalloyConnection,
   build: BuildStamp | undefined,
): Promise<void> {
   await atTableSite(
      ownedTarget,
      tableSiteContext(run, connection),
      (site) =>
         markOwnedTable(
            site,
            ownedTarget.physicalTableName,
            packageOwnerOf(run),
            build,
         ),
      { write: true },
   ).catch((err) =>
      logger.warn("Could not reach a built table to mark it", {
         sourceName: persistSource.name,
         code: errorCodeOf(err),
      }),
   );
}

/**
 * The build a table holds once `built` is in place, as its mark stamps it:
 * the generation its entry will name ({@link withInstructedGeneration}) at
 * the address it was built at, a reseed when it rebuilt an incremental table
 * in full. Undefined when the entry names no generation.
 */
function buildStampOf(
   built: ManifestEntry,
   instruction: BuildInstruction,
   address: string,
   /** A host instructed the build. */
   host: boolean,
): BuildStamp | undefined {
   const generation = withInstructedGeneration(built, instruction).generation;
   if (!isGeneration(generation)) return undefined;
   return {
      address,
      generation,
      reseed: built.refresh === "full" || instruction.reseed === true,
      ...(host ? { host: true } : {}),
      at: stampSecondsNow(),
   };
}

/**
 * Whether a stored table this source reads was built in this run, rather
 * than carried, seeded, answered "already built" or kept by a resume: the
 * source's own table
 * was built over the earlier copy, so a re-send of it builds again
 * (already_built.ts).
 */
function upstreamBuiltThisRun(
   run: InstructedRun,
   sourceID: string,
   address: string,
): boolean {
   const upstreams = new Set<string>(run.readFrom?.get(address) ?? []);
   for (const id of run.upstreamsBySourceID.get(sourceID) ?? []) {
      const upstream = run.planFacts.addressBySourceId[id];
      if (upstream !== undefined) upstreams.add(upstream);
   }
   for (const upstream of upstreams) {
      if (upstream === address || !run.builtAddresses.has(upstream)) continue;
      const reused = run.entries[upstream]?.reused;
      if (reused !== ALREADY_BUILT && reused !== RESUMED) return true;
   }
   return false;
}

/**
 * A resume's decision for one table (run_resume.ts): the entry it keeps,
 * read by this run's downstreams as a build is, under its quoted path; or,
 * when it does not keep it, `"moved"` once the instruction is moved one
 * generation past the old table's, so the table built again never takes
 * the build identity the run it resumes gave the old one. The instruction
 * is the run's own, so every later read of it (its record, stamp, entry)
 * agrees. Undefined for any other build.
 */
async function resumeKeepOrMove(
   run: InstructedRun,
   persistSource: PersistSource,
   instruction: BuildInstruction,
   sourceEntityId: string,
   connection: MalloyConnection,
   connectionName: string,
): Promise<ManifestEntry | "moved" | undefined> {
   const kept = await keptByResume({
      resumed: run.resumed,
      instruction,
      address: sourceEntityId,
      connection,
      upstreamBuilt: upstreamBuiltThisRun(
         run,
         persistSource.sourceID,
         sourceEntityId,
      ),
   });
   if (kept) {
      run.manifest.update(sourceEntityId, {
         tableName: TablePath.renderManifest(
            instruction.physicalTableName,
            connection.dialectName,
         ),
      });
      return kept;
   }
   const past = generationPastResumed(run.resumed, instruction, sourceEntityId);
   if (past === undefined) return undefined;
   instruction.generation = past;
   // Recorded before the build, as every write record is, so a later run
   // never mints the generation this one may swap in.
   await run.recordResumeMove?.({
      sourceEntityId: instruction.sourceEntityId,
      physicalTableName: instruction.physicalTableName,
      connectionName,
      generation: past,
   });
   return "moved";
}

/**
 * Record a gated source's failure: unless it is refused for its connection, as
 * the source's failure, and, for a build that ran or an ownership refusal, as
 * its table's, so no source sharing the table writes it, and each takes the
 * same reason. Any other check before the build (uniqueness, ...) is cheap to
 * run again for the next source.
 */
function recordGatedSourceFailure(
   run: InstructedRun,
   persistSource: PersistSource,
   { instruction, sourceEntityId, target }: GatedSource,
   buildErr: unknown,
   buildStartedAt: number | undefined,
): void {
   if (
      buildStartedAt !== undefined ||
      buildErr instanceof TableOwnershipError
   ) {
      run.failedTargets?.set(target, { sourceEntityId, err: buildErr });
   }
   recordInstructedBuildFailure(
      run,
      persistSource,
      instruction,
      sourceEntityId,
      buildErr,
      {
         kind: buildKindOf(run.compiled, persistSource.sourceID),
         tier: "database",
         // The method the build would have taken: a delta for a source whose
         // incremental refresh this run can act on.
         method:
            sourceIncrementalRefresh(run.incremental, persistSource, {
               physicalTableName: instruction.physicalTableName,
               sourceEntityId,
            }) !== undefined
               ? "delta"
               : "full",
         ...(buildStartedAt !== undefined
            ? { durationMs: Math.round(performance.now() - buildStartedAt) }
            : {}),
      },
   );
}

/** What a re-send's check reads of its run ({@link alreadyBuilt}). */
function resendSeams(
   run: InstructedRun,
   checkpoint: TargetCheckpoint | undefined,
): Pick<
   Parameters<typeof alreadyBuilt>[0],
   "targets" | "hostInstructed" | "runId" | "committed" | "owe" | "settleIntent"
> {
   const runId = run.buildMetadata?.publisherRunId;
   return {
      ...(run.targets ? { targets: run.targets } : {}),
      hostInstructed: run.planFacts.hostInstructed === true,
      ...(runId ? { runId } : {}),
      ...(run.committedBuild ? { committed: run.committedBuild } : {}),
      ...(checkpoint
         ? {
              owe: (names) => checkpoint.owe(names),
              settleIntent: {
                 record: (intent) => checkpoint.settling(intent),
                 clear: (owes) => checkpoint.settling(undefined, owes),
              },
           }
         : {}),
   };
}

/** What an instructed run reads of its own record and of the run it resumes. */
function recordSeams(
   options: Pick<
      InstructedBuildOptions,
      | "targets"
      | "committedBuild"
      | "resumed"
      | "recordResumeMove"
      | "buildRefusal"
      | "buildRefusalNow"
   >,
): Pick<
   InstructedRun,
   | "targets"
   | "committedBuild"
   | "resumed"
   | "recordResumeMove"
   | "buildRefusal"
   | "buildRefusalNow"
> {
   return {
      ...(options.buildRefusal ? { buildRefusal: options.buildRefusal } : {}),
      ...(options.buildRefusalNow
         ? { buildRefusalNow: options.buildRefusalNow }
         : {}),
      ...(options.targets ? { targets: options.targets } : {}),
      ...(options.committedBuild
         ? { committedBuild: options.committedBuild }
         : {}),
      ...(options.resumed ? { resumed: options.resumed } : {}),
      ...(options.recordResumeMove
         ? { recordResumeMove: options.recordResumeMove }
         : {}),
   };
}

/**
 * The run's record of the stored table `instruction` builds
 * (target_checkpoints.ts), at `address`, the content address it is built
 * at, or undefined when the run records none.
 */
function checkpointOf(
   run: InstructedRun,
   instruction: BuildInstruction,
   address: string,
   connectionName: string,
): TargetCheckpoint | undefined {
   return run.targets?.of({
      sourceEntityId: instruction.sourceEntityId,
      kind: "stored",
      address,
      ...(typeof instruction.generation === "number"
         ? { generation: instruction.generation }
         : {}),
      physicalTableName: instruction.physicalTableName,
      connectionName,
   });
}

/**
 * Record a stored table's build as swapped, with its entry
 * (target_checkpoints.ts). Never throws: the swap has happened, so a record
 * that fails is logged and the build stands.
 */
async function recordSwapped(
   checkpoint: TargetCheckpoint | undefined,
   built: ManifestEntry,
   run: InstructedRun,
   instruction: BuildInstruction,
): Promise<void> {
   if (!checkpoint) return;
   try {
      await checkpoint.phase("swapped", { entry: built });
   } catch (err) {
      logger.warn("Could not record a built table on its run's targets", {
         runId: run.buildMetadata?.publisherRunId,
         sourceEntityId: instruction.sourceEntityId,
         code: errorCodeOf(err),
      });
   }
}

/** A stored table's node in the run's walk (run_walk.ts). */
interface StoredNode extends WalkNode {
   sourceID: string;
   connectionName: string;
}

/**
 * The instructed tier: a run's build loop, shared by auto-run and orchestrated
 * builds. It walks the instructions in dependency order, gates each source,
 * hands it to its tier (source_build.ts) and records what came of it on the
 * run.
 */
export class InstructedBuild {
   constructor(
      private readonly seams: {
         /**
          * One source's build. The service passes this from its run
          * collaborators, so a spec can hand it.
          */
         buildOneSource: (
            options: SourceBuildOptions,
         ) => Promise<ManifestEntry>;
         /**
          * An auto-run refused a table at the author's `name=` because it is
          * not provably this package's (table_ownership.ts): the package's
          * older entries for that table are retired and the package rebound,
          * so it answers the source live instead of from rows another
          * package may have written. Absent: nothing is retired.
          */
         tableNotOwned: (
            environmentName: string,
            packageName: string,
            target: OwnedTableTarget,
         ) => Promise<void>;
      },
   ) {}

   /**
    * Quote a seeded upstream's physical path for the in-memory build Manifest,
    * mirroring the CREATE side ({@link TablePath.renderManifest}) so a downstream
    * resolves it on a case-folding engine. Quoted for its own connection's
    * dialect; with no connection named, for the one dialect every connection
    * of this build shares. Undefined, never the name as given, when no dialect
    * is found: the seed is not bound, and a downstream fails its own
    * compile (a strict miss). Throws
    * {@link UnquotableIdentifierError} for a name its dialect cannot quote.
    */
   private quoteSeedTablePath(
      sourceEntityId: string,
      physicalTableName: string,
      connectionName: string | undefined,
      connections: Map<string, MalloyConnection>,
   ): string | undefined {
      if (connectionName) {
         const connection = connections.get(connectionName);
         if (connection) {
            return TablePath.renderManifest(
               physicalTableName,
               connection.dialectName,
            );
         }
         recordManifestBindDegraded();
         logger.warn(
            "Seeded upstream names a connection not present in this build; " +
               "not binding it for downstream reads",
            { sourceEntityId, connectionName },
         );
         return undefined;
      }
      // An older caller names no connection: the build's own dialect, when
      // its connections agree on one.
      const dialects = new Set(
         [...connections.values()].map((c) => c.dialectName),
      );
      if (dialects.size === 1) {
         return TablePath.renderManifest(physicalTableName, [...dialects][0]);
      }
      logger.warn(
         "Seeded upstream names no connection, and this build's connections " +
            "do not share one dialect to quote it in; not binding it for " +
            "downstream reads",
         { sourceEntityId },
      );
      return undefined;
   }

   /**
    * Shared build loop for both auto-run and orchestrated builds. Seeds the
    * manifest with carried-forward (reused) upstream entries so downstream
    * references resolve, then builds each instructed source in dependency
    * order. Returns the full entry map (carried + freshly built). The package
    * was compiled by the caller; this runs outside the package lock.
    */
   async run(options: InstructedBuildOptions): Promise<{
      entries: Record<string, ManifestEntry>;
      failures: Record<string, SourceFailure>;
      /**
       * Instructed sources the eligibility gate refused, metered as refused.
       * `refusalsInFailures` of them are also in `failures` (the one failure
       * of an address nothing built); the rest are in `refusedSources`.
       */
      sourcesRefused: number;
      refusalsInFailures: number;
      /**
       * Refused sources `failures` does not report, by sourceID, each with its
       * own reason ({@link settleRefusals}): one whose table an eligible
       * sibling built (the table stands and serves its eligible sources, and
       * only these answer live), and one on an address whose failure is
       * another source's.
       */
      refusedSources: Record<string, RefusedSource>;
      /** The run metadata value for the uniqueness checks, when any ran. */
      uniquenessChecks?: ReturnType<UniquenessLedger["toMetadata"]>;
      /** See {@link InstructedRun.readFrom}. */
      readFrom?: ReadonlyMap<string, readonly string[]>;
   }> {
      const {
         compiled,
         environment,
         instructions,
         seedEntries,
         signal,
         owner,
         buildMetadata,
         incremental,
         priorRefusals = [],
         clearedTiers,
         hostInstructed = false,
         uniqueness,
         packageRuns,
      } = options;
      const { builds, tables, connections } = compiled;
      const index = indexInstructions(instructions, tables);
      // The connections that may share a digest, read before any build:
      // every one when they cannot be read (fail closed).
      const digestPeers = environment.digestSharedConnections
         ? await environment.digestSharedConnections()
         : { has: () => true };
      const run: InstructedRun = {
         compiled,
         environment,
         owner,
         buildMetadata,
         incremental,
         clearedTiers,
         ...(options.freshness ? { freshness: options.freshness } : {}),
         ...(options.onBuildStarted
            ? { onBuildStarted: options.onBuildStarted }
            : {}),
         ...(options.rebuiltToVerify && !hostInstructed
            ? { rebuiltToVerify: options.rebuiltToVerify }
            : {}),
         ...recordSeams(options),
         index,
         // Once per run: it depends only on the plan.
         planFacts: {
            ...chainedPlanFacts(compiled),
            hostInstructed,
            materializePlans: materializePlansOf(tables),
            digestSharedConnections: digestPeers,
         },
         ...this.seedInstructedRun(seedEntries, connections),
         failures: {},
         resolvedInstructions: new Set(),
         failedBySourceID: new Map(),
         inputRefusals: new Map(),
         upstreamsBySourceID: edgesBySourceID(builds),
         failedReasons: [],
         refusals: [],
         pendingRefusals: [],
         priorRefusedIDs: new Set(priorRefusals.map((r) => r.sourceID)),
         builtAddresses: new Set(),
         builtSources: [],
         writtenTargets: new Map(),
         failedTargets: new Map(),
         ...(uniqueness ? { uniqueness } : {}),
         ...(packageRuns ? { packageRuns } : {}),
         signal,
      };
      assertNoTableCollisions(builds, compiled, index);

      for (const build of builds) {
         if (!connections.get(build.connectionName)) {
            throw new BadRequestError(
               `Connection '${build.connectionName}' not found`,
            );
         }
      }
      const instructed = new Set(instructions.map((i) => i.sourceEntityId));
      const others =
         options.otherBuilders?.({
            entries: () => walkVisibleEntries(run, instructed),
            readFrom: () => run.readFrom,
            inputRefusals: () => unbuiltInputRefusals(run),
         }) ?? [];
      // One walk of every table, whatever its mechanism (run_walk.ts): a
      // cancel stops it before its next node, of any kind.
      await walkBuildGraph(
         [this.storedBuilder(run, builds, tables, connections), ...others],
         run.signal,
      );
      await this.carryEntrySchemas(run, seedEntries, connections);
      // Stopped during the last table: the walk has nothing left to check
      // before, so the run settles CANCELLED here rather than committing a
      // partial manifest that would serve.
      if (run.signal?.aborted) throw new BuildCancelledError();
      recordUnresolvedInstructions(run, instructions, options);
      const settled = settleRefusals(run);
      const otherFailures = Object.assign(
         {},
         ...others.map((b) => b.failures()),
      ) as Record<string, SourceFailure>;
      // A table of another mechanism this run built is something built: a
      // stored source's failure or refusal is then its own, and the run
      // commits (failure isolation, whatever the kind).
      const builtNothing =
         run.builtSources.length === 0 && builtByAll(others) === 0;

      // A run that produced nothing must not report success with errors
      // attached.
      if (builtNothing && run.failedReasons.length > 0) {
         throw failedRunError(
            run,
            settled,
            new BuildRunFailedError(
               [
                  ...run.failedReasons,
                  ...run.refusals.map((e) => e.message),
                  ...priorRefusals.map((r) => r.message),
                  ...Object.values(otherFailures).map((f) => f.reason),
               ].join("; "),
               // Every source's own answer (a refusal is recorded in
               // `failures` as `false` too), plus auto-run's refusals, which
               // never reached this loop and are deterministic.
               combineRetryable([
                  ...Object.values(run.failures).map((f) => f.retryable),
                  ...priorRefusals.map(() => false),
                  ...Object.values(otherFailures).map((f) => f.retryable),
               ]),
            ),
            otherFailures,
         );
      }
      // Every instructed source was refused by its own gate: the refusal is
      // the answer. Not when a source its own gate admits was held back only
      // because a database sibling on its table is refused: the address
      // fails in `failures`, as an address with a refused source always
      // has, and the run is not failed for it.
      if (builtNothing && run.refusals.length > 0 && !run.heldBackBySibling) {
         // A table of another mechanism failed beside the refusals: the run
         // failed, and its retry answer is every failure's, as above, never
         // the refusal's alone (a transient extract failure stays
         // retryable).
         if (Object.keys(otherFailures).length > 0) {
            throw failedRunError(
               run,
               settled,
               new BuildRunFailedError(
                  [
                     ...run.refusals.map((e) => e.message),
                     ...priorRefusals.map((r) => r.message),
                     ...Object.values(otherFailures).map((f) => f.reason),
                  ].join("; "),
                  combineRetryable([
                     ...Object.values(run.failures).map((f) => f.retryable),
                     ...priorRefusals.map(() => false),
                     ...Object.values(otherFailures).map((f) => f.retryable),
                  ]),
               ),
               otherFailures,
            );
         }
         throw failedRunError(
            run,
            settled,
            allSourcesRefusedError(run.refusals),
         );
      }

      return {
         entries: Object.assign(
            { ...run.entries },
            ...others.map((b) => b.entries()),
         ) as Record<string, ManifestEntry>,
         failures: { ...run.failures, ...otherFailures },
         sourcesRefused: run.refusals.length,
         ...settled,
         ...(uniqueness?.toMetadata()
            ? { uniquenessChecks: uniqueness.toMetadata() }
            : {}),
         ...(run.readFrom ? { readFrom: run.readFrom } : {}),
      };
   }

   /**
    * Retire this package's entries for a table at its author's `name=` that
    * it cannot prove its own (`tableNotOwned`); best-effort.
    */
   private async retireNotOwned(
      run: InstructedRun,
      persistSource: PersistSource,
      ownedTarget: OwnedTableTarget,
   ): Promise<void> {
      const pkg = runPackageOf(run);
      if (!pkg) return;
      await this.seams
         .tableNotOwned(pkg.environmentName, pkg.packageName, ownedTarget)
         .catch((retireErr) => {
            if (retireErr instanceof LockOrderError) throw retireErr;
            logger.warn(
               "Could not retire a package's entries for a table it does not own",
               {
                  sourceName: persistSource.name,
                  code: errorCodeOf(retireErr),
               },
            );
         });
   }

   /**
    * Refuse an auto-run's build at the author's `name=` unless the name is
    * free or this package's (assertTableOwnable). This package's records are
    * read only for a table with no mark.
    */
   private async assertOwnable(
      run: InstructedRun,
      // The source whose `name=` this is, which every message names: the
      // refusal is shared with each source on the table (failedTargets).
      sourceName: string,
      target: OwnedTableTarget,
      connection: MalloyConnection,
   ): Promise<void> {
      const packageRuns = run.packageRuns;
      const pkg = runPackageOf(run);
      const owner = packageOwnerOf(run);
      let reached = false;
      await atTableSite(
         target,
         tableSiteContext(run, connection),
         async (site) => {
            reached = true;
            await assertTableOwnable(
               site,
               target,
               owner,
               sourceName,
               async () =>
                  !!packageRuns &&
                  !!pkg &&
                  packageRecordsName(await packageRuns(), target),
            );
         },
      );
      if (!reached) {
         await assertTableOwnable(
            undefined,
            target,
            owner,
            sourceName,
            async () => false,
         );
      }
   }

   /**
    * Every carried database entry carries its columns, as a built one
    * does: a host's reference and a bound manifest's entry carry none.
    */
   private async carryEntrySchemas(
      run: InstructedRun,
      seedEntries: Record<string, ManifestEntry>,
      connections: RunPlan["connections"],
   ): Promise<void> {
      await carriedEntrySchemas(
         run.entries,
         Object.keys(seedEntries).filter(
            (address) =>
               !run.builtAddresses.has(address) &&
               run.entries[address] === seedEntries[address],
         ),
         (name) =>
            name === undefined
               ? connections.size === 1
                  ? [...connections.values()][0]
                  : undefined
               : connections.get(name),
      );
   }

   /**
    * The stored mechanism's builder (run_walk.ts): every planned table, each
    * after every table it reads (a rollup after its base, through the
    * plan's edges), so an upstream this run builds is there to read. A
    * source records its own failure; one whose upstream failed is refused
    * by its own build.
    */
   private storedBuilder(
      run: InstructedRun,
      builds: RunPlan["builds"],
      tables: RunPlan["tables"],
      connections: RunPlan["connections"],
   ): MechanismBuilder<StoredNode> {
      // Each source after every source it reads, across builds: a
      // downstream's edges (a persisted view, query or rollup) may name a
      // source another build orders, and the instructions' own order is
      // never read.
      const edges = edgesBySourceID(builds);
      const nodes: StoredNode[] = sourcesInDependencyOrder(builds).map(
         ({ sourceID, connectionName }) => ({
            keys: [storedKey(sourceID)],
            upstreams: (edges.get(sourceID) ?? []).map(storedKey),
            sourceID,
            connectionName,
         }),
      );
      return {
         mechanism: "stored",
         nodes: () => nodes,
         build: async (node) => {
            // Ordered (it may order others), but a plan with no table for
            // it builds nothing.
            const table = tables[node.sourceID];
            if (!table) return;
            await this.buildInRun(
               run,
               table.source,
               node.connectionName,
               connections.get(node.connectionName)!,
            );
         },
         built: () => run.builtSources.length,
         entries: () => run.entries,
         failures: () => run.failures,
      };
   }

   /** One source's turn in the run's loop, under its span. */
   private async buildInRun(
      run: InstructedRun,
      persistSource: PersistSource,
      connectionName: string,
      connection: MalloyConnection,
   ): Promise<void> {
      if (run.signal?.aborted) throw new BuildCancelledError();
      await withSpan(
         "publisher.materialization.build_source",
         // Nested under the run's span, which names the package.
         { "malloy.source": persistSource.name },
         () =>
            this.buildInstructedSource(
               run,
               persistSource,
               connectionName,
               connection,
            ),
      );
   }

   /**
    * The build Manifest and entry map a run starts from: every carried-forward
    * entry, so references to an upstream this run does not rebuild resolve.
    */
   private seedInstructedRun(
      seedEntries: Record<string, ManifestEntry>,
      connections: RunPlan["connections"],
   ): Pick<InstructedRun, "manifest" | "entries"> {
      // Accumulates physical names as sources build so downstreams resolve to
      // them. Always strict: an upstream neither built nor seeded fails the
      // compile (runtime-manifest-strict-miss), never recomputed live.
      const manifest = new Manifest();
      manifest.strict = true;
      const entries: Record<string, ManifestEntry> = {};
      for (const [sourceEntityId, entry] of Object.entries(seedEntries)) {
         if (entry.physicalTableName) {
            // The build Manifest feeds a downstream `FROM` verbatim, so it needs
            // the quoting the table was CREATEd with. `entries` (the committed
            // manifest) keeps the logical, unquoted name.
            let tableName: string | undefined;
            try {
               tableName = this.quoteSeedTablePath(
                  sourceEntityId,
                  entry.physicalTableName,
                  entry.connectionName,
                  connections,
               );
            } catch (err) {
               if (!(err instanceof UnquotableIdentifierError)) throw err;
               // A name its dialect cannot quote is not bound: a downstream
               // fails its own compile (a strict miss), and the rest of the
               // run goes on.
               logger.warn(
                  "Seeded upstream's table name cannot be quoted for its dialect; " +
                     "not binding it for downstream reads",
                  { sourceEntityId, code: errorCodeOf(err) },
               );
            }
            if (tableName !== undefined) {
               manifest.update(sourceEntityId, { tableName });
            }
         }
         entries[sourceEntityId] = entry;
      }
      return { manifest, entries };
   }

   /**
    * One persist source's turn in the build loop: resolve its instruction, gate
    * it, and build it — recording the outcome on `run`. A source that fails or is
    * refused is recorded and returns normally; only an orchestration failure
    * throws.
    */
   private async buildInstructedSource(
      run: InstructedRun,
      persistSource: PersistSource,
      graphConnectionName: string,
      connection: MalloyConnection,
   ): Promise<void> {
      const gated = this.gateInstructedSource(
         run,
         persistSource,
         graphConnectionName,
      );
      if (!gated) return;
      const { instruction, sourceEntityId, target } = gated;
      const { compiled } = run;
      const refused = run.buildRefusal?.(persistSource);
      if (refused) {
         recordGatedSourceFailure(
            run,
            persistSource,
            gated,
            refused,
            undefined,
         );
         return;
      }
      const overStored = overStoredUpstreamSource(run, persistSource);
      // A rollup the plan built over its base's table, over the table this
      // run holds for it: refused, as the source's own failure, when there
      // is none it can read.
      let overBase: PersistSource | undefined;
      try {
         overBase =
            overStored === undefined
               ? await overStoredBaseSource(
                    run,
                    persistSource,
                    gated,
                    connection,
                 )
               : undefined;
      } catch (err) {
         recordGatedSourceFailure(run, persistSource, gated, err, undefined);
         return;
      }
      // Asked again before its table replaces the served one, of what the
      // build compiles: an input that only a stored table it reads was built
      // from does not stop it.
      const compiledSource = overStored ?? overBase ?? persistSource;
      const root = sourceDefOf(compiledSource);
      const modelDef = plannedModelDefOf(compiledSource);
      const assertInputsHold = async () => {
         const refused = await run.buildRefusalNow?.(
            persistSource.name,
            root,
            modelDef,
         );
         if (refused) throw refused;
      };
      const built = await this.buildGatedSource(
         run,
         compiledSource,
         graphConnectionName,
         connection,
         gated,
         assertInputsHold,
         overStored !== undefined,
      );
      if (!built) return;
      const provenanced = withBuiltProvenance(
         run,
         sourceEntityId,
         withRollupUpstreamReuse(run, persistSource, sourceEntityId, built),
         connection,
      );
      // A build answered "already built" from its record keeps the key
      // checks its build recorded: checked now, they would describe today's
      // inputs, not the table's. One read back from its stamp carries none,
      // so its keys are checked now, the only evidence there is.
      const checked =
         built.reused === ALREADY_BUILT &&
         !run.readBackAddresses?.has(sourceEntityId)
            ? provenanced
            : await this.checkedKeys(
                 run,
                 persistSource,
                 graphConnectionName,
                 connection,
                 sourceEntityId,
                 provenanced,
              );
      const entry = withInstructedGeneration(checked, instruction);
      // The served name holds this build, and the entry says what it is.
      // Best-effort: the table is in place whatever comes of the write.
      await recordSwapped(
         checkpointOf(run, instruction, sourceEntityId, graphConnectionName),
         entry,
         run,
         instruction,
      );
      run.builtSources.push(persistSource.name);
      if (entry.reused === ALREADY_BUILT) {
         // Built by an earlier run: counted as reused, never as a build.
         reportSourceReused(
            buildKindOf(compiled, persistSource.sourceID),
            "database",
         );
         logger.info("A re-sent instruction was already built; nothing built", {
            sourceName: persistSource.name,
            sourceEntityId,
            physicalTableName: instruction.physicalTableName,
            generation: entry.generation,
         });
      } else {
         reportSourceBuilt(
            {
               kind: buildKindOf(compiled, persistSource.sourceID),
               tier: "database",
               sourceEntityId,
               sourceName: persistSource.name,
               physicalTableName: instruction.physicalTableName,
            },
            entry,
         );
      }
      run.entries[sourceEntityId] = entry;
      run.builtAddresses.add(sourceEntityId);
      run.writtenTargets.set(target, {
         sourceEntityId,
         sourceName: persistSource.name,
      });
   }

   /**
    * The gates before one instructed source's build: its instruction, its
    * eligibility, a database sibling's refusal, and
    * another route to a table this run built or failed. What the build needs,
    * or undefined when the source is not built (any refusal recorded).
    */
   private gateInstructedSource(
      run: InstructedRun,
      persistSource: PersistSource,
      graphConnectionName: string,
   ): GatedSource | undefined {
      const { compiled } = run;
      const resolved = resolveInstruction(run.index, persistSource, compiled);
      if (!resolved) return undefined;
      const { instruction, orchestrated } = resolved;
      run.resolvedInstructions.add(instruction);

      if (this.refuseIneligibleInstructedSource(run, persistSource, resolved)) {
         return undefined;
      }

      // The manifest is keyed by the CONTENT sourceEntityId (what Malloy
      // recomputes to resolve upstream references), not the instruction's
      // identity. A sourceID match has not computed it yet.
      const sourceEntityId =
         resolved.sourceEntityId ??
         plannedAddressOf(
            compiled,
            persistSource.sourceID,
            persistSource,
            compiled.tables[persistSource.sourceID]?.target,
         );

      // Dispatched for the address the plan the host read gave it: a run
      // whose definition compiles to another now (its upstream changed at
      // its origin) builds nothing, and reports its failure under the
      // address it was dispatched for, never moved to the new one.
      if (orchestrated && instruction.sourceEntityId !== sourceEntityId) {
         recordInstructedBuildFailure(
            run,
            persistSource,
            instruction,
            instruction.sourceEntityId,
            new DefinitionChangedError(
               persistSource.name,
               instruction.sourceEntityId,
               sourceEntityId,
            ),
            {
               kind: buildKindOf(compiled, persistSource.sourceID),
               tier: "database",
               method: "full",
            },
         );
         return undefined;
      }

      // A host-supplied name its dialect cannot quote (it does not parse, or
      // holds a part the dialect cannot hold) fails the same way on every
      // attempt, so this source alone is refused, not built and retried.
      const unquotable = unquotableTargetName(persistSource, instruction);
      if (unquotable) {
         recordPendingRefusal(
            run,
            persistSource,
            instruction,
            sourceEntityId,
            new MaterializationEligibilityError({
               message:
                  `'${persistSource.name}' is not built: its table name ` +
                  `cannot be written as SQL. ${unquotable}`,
            }),
            true,
         );
         return undefined;
      }

      // A database table is served by its address, so the bind refuses the
      // whole address when any source on it is refused
      // (collectDatabaseSourceEligibility). Building it would write a table
      // nothing serves; refuse this source with its sibling's reason instead,
      // so every source on the address gets one outcome whatever the order.
      const sibling = databaseRefusalOn(
         run,
         sourceEntityId,
         persistSource.sourceID,
      );
      if (sibling) {
         recordPendingRefusal(
            run,
            persistSource,
            instruction,
            sourceEntityId,
            new MaterializationEligibilityError({
               reason: sibling.reason,
               message:
                  `'${persistSource.name}' is not built: it shares its ` +
                  `table with '${sibling.name}', which the eligibility ` +
                  `gate refuses for a database build, and a database ` +
                  `table is served to every source on it. ` +
                  sibling.message,
            }),
            false,
         );
         run.heldBackBySibling = true;
         return undefined;
      }

      // One physical table, written once. A base and its extension (`#@
      // persist` is inherited) compile to the same address, and a source used
      // across models appears in several builds. Only the same-content case is
      // decided here; DIFFERENT definitions on one table were reported and
      // refused by assertNoTableCollisions.
      const target = tableKey(
         instructedTable(instruction, graphConnectionName),
         tableNamesFoldCase(persistSource.dialectName),
      );
      const written = run.writtenTargets.get(target);
      if (written && written.sourceEntityId === sourceEntityId) {
         // Another route to the same table: nothing to build or record.
         logger.debug("Skipping a source whose table this run built", {
            sourceName: persistSource.name,
            builtAs: written.sourceName,
            physicalTableName: instruction.physicalTableName,
         });
         return undefined;
      }
      // Another route to a table whose build failed this run: the same
      // content fails the same way, so the source takes that failure (its
      // reason and code) without running the build again.
      const failedHere = run.failedTargets?.get(target);
      if (failedHere && failedHere.sourceEntityId === sourceEntityId) {
         recordInstructedBuildFailure(
            run,
            persistSource,
            instruction,
            sourceEntityId,
            failedHere.err,
            {
               kind: buildKindOf(compiled, persistSource.sourceID),
               tier: "database",
               method: "full",
            },
         );
         return undefined;
      }
      return { instruction, orchestrated, sourceEntityId, target };
   }

   /**
    * One gated source's build, guarded: its `name=` ownership, its inlined
    * join_one checks, the build itself and its ownership mark. The entry it
    * built, or undefined when it failed (its failure recorded).
    */
   private async buildGatedSource(
      run: InstructedRun,
      persistSource: PersistSource,
      graphConnectionName: string,
      connection: MalloyConnection,
      { instruction, orchestrated, sourceEntityId, target }: GatedSource,
      assertInputsHold: () => Promise<void>,
      /** `persistSource` is a view or query compiled over its upstreams' tables. */
      overStoredUpstreams = false,
   ): Promise<ManifestEntry | undefined> {
      const { compiled } = run;
      // An auto-run's table at the author's own `name=`, which another
      // package on the same schema may hold (table_ownership.ts). Every other
      // auto-run name is the package's own by construction.
      const ownedTarget = authorNamedTarget(
         run,
         persistSource,
         instruction,
         orchestrated,
      );
      let entry: ManifestEntry | undefined;
      // Set once the build itself starts: a source that fails before it
      // (ownership, uniqueness) ran no build to time.
      let buildStartedAt: number | undefined;
      // The run's record of this table, each phase written before the step
      // it guards (target_checkpoints.ts).
      let checkpoint = checkpointOf(
         run,
         instruction,
         sourceEntityId,
         graphConnectionName,
      );
      const checkBuildAndMark = async (): Promise<ManifestEntry> => {
         // A `name=` another package holds fails the source before anything
         // is written, the uniqueness check included.
         if (ownedTarget) {
            await this.assertOwnable(
               run,
               authorNamedInstructions(run).get(instruction) ??
                  persistSource.name,
               ownedTarget,
               connection,
            );
         }

         // A view or query over a pair table, and an extension table over
         // a pair-table parent, rely on the leaf key check that table
         // recorded: refused before anything is written when it failed or
         // is not recorded (pair_leaf_gate.ts).
         assertPairLeafKeys(run, persistSource);

         // A resume commits again the table the run it resumes already
         // swapped into place, and builds nothing (run_resume.ts).
         const resumeAt = await resumeKeepOrMove(
            run,
            persistSource,
            instruction,
            sourceEntityId,
            connection,
            graphConnectionName,
         );
         if (resumeAt === "moved") {
            checkpoint = checkpointOf(
               run,
               instruction,
               sourceEntityId,
               graphConnectionName,
            );
         } else if (resumeAt) {
            return resumeAt;
         }

         // A re-sent instruction for a build that already happened commits
         // that build's entry and builds nothing (already_built.ts).
         const proof = await resendProof(
            run,
            persistSource,
            instruction,
            sourceEntityId,
            connection,
            checkpoint,
         );
         if (proof && "entry" in proof) {
            if (proof.readBack) {
               (run.readBackAddresses ??= new Set()).add(sourceEntityId);
            }
            return decoratedEntry(compiled, persistSource, proof.entry);
         }
         const buildInstruction: BuildInstruction = proof?.reseed
            ? { ...instruction, reseed: true }
            : instruction;

         // An inlined join_one must match at most one row: checked on
         // the source's own connection before anything is written.
         // Every run checks the relation the build reads: a joined stored
         // side's table when the build reads it (storedJoinOf), host-driven
         // runs included. Auto-run also skips one whose joined table
         // provably did not change since it last passed (inline_uniqueness.ts).
         await assertInlinedJoinsUnique(
            compiled.tables[persistSource.sourceID]?.materialize,
            connection,
            orchestrated ? undefined : run.uniqueness,
            (check) =>
               storedJoinOf(run, persistSource, graphConnectionName, check),
            keyCollationReader(graphConnectionName, connection),
         );

         // From here this source's table may change: no pass recorded
         // against it holds any longer, whether or not the build succeeds.
         run.uniqueness?.markWritten(
            sourceEntityId,
            writtenTableIdentity(instruction, graphConnectionName),
         );

         buildStartedAt = performance.now();
         run.onBuildStarted?.(instruction, ownedTarget !== undefined);
         let built = await this.seams.buildOneSource({
            persistSource,
            instruction: buildInstruction,
            connection,
            manifest: run.manifest,
            environment: run.environment,
            builtEntries: run.entries,
            builtThisRun: run.builtAddresses,
            buildMetadata: run.buildMetadata,
            incremental: run.incremental,
            // The CONTENT address, distinct from the instruction's
            // caller-assigned identity: the ledger is keyed by it so a
            // boundary can never be read against different SQL.
            contentSourceEntityId: sourceEntityId,
            planFacts: run.planFacts,
            ...(overStoredUpstreams ? { overStoredUpstreams } : {}),
            ...rollupOptions(compiled.tables[persistSource.sourceID]),
            ...(run.signal ? { signal: run.signal } : {}),
            assertInputsHold,
            ...(checkpoint ? { checkpoint } : {}),
            stampAs: {
               owner: packageOwnerOf(run),
               address: sourceEntityId,
               ...(run.planFacts.hostInstructed === true ? { host: true } : {}),
               ...(run.buildMetadata?.publisherRunId
                  ? { run: run.buildMetadata.publisherRunId }
                  : {}),
            },
         });
         built = decoratedEntry(compiled, persistSource, built);
         // Every database table a build writes carries the package's mark,
         // whoever named it (an author's name=, Publisher, or a host's
         // instruction), so a caller's drop can prove the table is this
         // package's once its run's record is gone. Best-effort, after the
         // build: it never changes what was built or what is served.
         const markTarget = ownedTarget ?? builtDatabaseTarget(run, built);
         if (markTarget) {
            await markBuiltOwnedTable(
               run,
               persistSource,
               markTarget,
               connection,
               buildStampOf(
                  built,
                  instruction,
                  sourceEntityId,
                  run.planFacts.hostInstructed === true,
               ),
            );
         }
         return built;
      };
      try {
         // At an author's `name=`, held from the ownership check until the
         // mark is written, so another package building the same name at
         // once waits, then sees the mark.
         entry = ownedTarget
            ? await withOwnedNameLock(
                 ownedTarget.physicalTableName,
                 checkBuildAndMark,
              )
            : await checkBuildAndMark();
      } catch (buildErr) {
         // Only a build that began wrote anything to record.
         if (buildStartedAt !== undefined) await checkpoint?.failed();
         // Retired once the name's lock is let go: the retire takes the
         // table, package and version locks (run/README.md).
         if (ownedTarget && buildErr instanceof TableOwnershipError) {
            await this.retireNotOwned(run, persistSource, ownedTarget);
         }
         recordGatedSourceFailure(
            run,
            persistSource,
            { instruction, orchestrated, sourceEntityId, target },
            buildErr,
            buildStartedAt,
         );
         return undefined;
      }
      return entry;
   }

   /**
    * A fresh build's entry with the key checks its table passed: the pair
    * leaf checks, then the contract's own keys, before the entry is
    * reported, so its contract carries what they found.
    */
   private async checkedKeys(
      run: InstructedRun,
      persistSource: PersistSource,
      graphConnectionName: string,
      connection: MalloyConnection,
      sourceEntityId: string,
      built: ManifestEntry,
   ): Promise<ManifestEntry> {
      const materialize =
         run.compiled.tables[persistSource.sourceID]?.materialize;
      const leafChecks = await runPairLeafKeyChecks(
         pairLeafKeyChecksOf(materialize),
         connection,
         persistSource.name,
      );
      const withLeaves = withLeafKeys(
         built,
         leafChecks,
         materialize ? pairLeafContractKeys(materialize) : [],
         run.rebuiltToVerify?.has(sourceEntityId) === true,
      );
      return withContractKeys(
         withLeaves,
         await checkBuiltKeys(
            run,
            persistSource,
            graphConnectionName,
            connection,
            withLeaves,
         ),
      );
   }

   /**
    * Gate one instructed source, recording a refusal as that source's failure.
    * Returns true when the source was refused and must not be built.
    */
   private refuseIneligibleInstructedSource(
      run: InstructedRun,
      persistSource: PersistSource,
      resolved: ResolvedInstruction,
   ): boolean {
      const { compiled } = run;
      const { instruction } = resolved;
      // Auto-run refused it and reported it already; it reaches the loop only
      // through an eligible sibling's instruction on the same address.
      if (run.priorRefusedIDs.has(persistSource.sourceID)) return true;
      // A refusal fails THIS source, not the run (as in
      // deriveSelfInstructions), and is reported in `failures` because an
      // absent entry reads as "built". A host building from the plan never
      // instructs a refused source, so reaching the catch means the plan and
      // this gate disagreed.
      try {
         // Every instruction, host-supplied ones included (gated, not
         // trusted), takes the database gate, unless auto-run already cleared
         // the source. Its own placement and parameters, never a sibling's
         // (assertPlacementNamed, assertNoUnboundParameter).
         assertPlacementNamed(persistSource);
         assertNoUnboundParameter(persistSource);
         assertKeyable(persistSource);
         if (!run.clearedTiers?.has(persistSource.sourceID)) {
            assertTierEligible(persistSource, tierGateInputs(compiled));
         }
         // Read from the configuration now: a destination added since the
         // plan can make a managed connection's write credentials ambiguous.
         assertManagedWriteResolvable(run.environment, persistSource);
      } catch (err) {
         if (!(err instanceof MaterializationEligibilityError)) throw err;
         // Keyed by the caller's address: a refused source may have no
         // content address (getSQL throws for a given or free parameter).
         const failedKey =
            resolved.sourceEntityId ?? instruction.sourceEntityId;
         recordPendingRefusal(
            run,
            persistSource,
            instruction,
            // Keyed by the caller's address: a refused source may have no
            // content address (getSQL throws for a given or free parameter).
            failedKey,
            err,
            true,
         );
         return true;
      }
      return false;
   }
}

/**
 * Where an auto-run writes a source's table at an author's own `name=`, or
 * undefined: a host-instructed build (the host chose the name), a name
 * Publisher chose (its readable name, hashed over the package and the
 * version, so no other package writes it), or a run that cannot say whose it
 * is. Decided by the instruction, not the source: every source sharing the
 * address builds the one instruction. An auto-run gives each `name=` its own
 * address (foldDistinctTableNames); an instruction a run is handed may still
 * name one table for sources that differ, so a sibling with no `name=` of its
 * own that writes an author's name is checked as the author's source is.
 */
function authorNamedTarget(
   run: InstructedRun,
   persistSource: PersistSource,
   instruction: BuildInstruction,
   orchestrated: boolean,
): OwnedTableTarget | undefined {
   if (orchestrated || run.planFacts.hostInstructed) return undefined;
   if (!runPackageOf(run)) return undefined;
   if (!authorNamedInstructions(run).has(instruction)) return undefined;
   return {
      physicalTableName: instruction.physicalTableName,
      connectionName: persistSource.connectionName,
   };
}

/** Each run's {@link authorNamedInstructions}, computed once. */
const authorNamedByRun = new WeakMap<
   InstructedRun,
   Map<BuildInstruction, string>
>();

/**
 * The run's instructions written at an author's own `name=`, each with the
 * name of the first source that declares it: those a source with that
 * `name=` resolves to, at that name.
 */
function authorNamedInstructions(
   run: InstructedRun,
): Map<BuildInstruction, string> {
   let named = authorNamedByRun.get(run);
   if (!named) {
      named = new Map();
      for (const { source } of Object.values(run.compiled.tables)) {
         if (!hasAuthorTableName(run.compiled, source)) continue;
         const instruction = resolveInstruction(
            run.index,
            source,
            run.compiled,
         )?.instruction;
         if (
            instruction?.physicalTableName === selfAssignTableName(source) &&
            !named.has(instruction)
         ) {
            named.set(instruction, source.name);
         }
      }
      authorNamedByRun.set(run, named);
   }
   return named;
}

/** The environment and package a run builds, when it says. */
function runPackageOf(
   run: InstructedRun,
): { environmentName: string; packageName: string } | undefined {
   const environmentName =
      run.buildMetadata?.context.environment ??
      run.environment.getEnvironmentName();
   const packageName =
      run.buildMetadata?.context.package ?? run.owner?.packageName;
   return environmentName && packageName
      ? { environmentName, packageName }
      : undefined;
}

/** The package a run's tables are marked as built by. */
function packageOwnerOf(run: InstructedRun): string {
   return packageOwner(
      run.buildMetadata?.context.environment ??
         run.environment.getEnvironmentName() ??
         "",
      run.buildMetadata?.context.package ?? run.owner?.packageName ?? "",
   );
}

/**
 * How a run reaches a table's site: the source's connection (the one this
 * build holds, when given), or the destination the run builds into.
 */
export function tableSiteContext(
   run: Pick<InstructedRun, "compiled" | "environment" | "buildMetadata">,
   connection?: MalloyConnection,
): TableSiteContext {
   const context = run.buildMetadata?.context;
   return {
      // The run's own statements carry its metadata, as its builds do.
      ...(context
         ? {
              runOptions: (name: string) =>
                 statementRunOptions(run.environment, name, context),
           }
         : {}),
      connectionFor: (name) =>
         (connection && connection.name === name ? connection : undefined) ??
         run.compiled.connections.get(name),
      destinationFor: (name) => {
         try {
            return run.environment.getStorageDestination(name);
         } catch {
            return undefined;
         }
      },
      environmentPath: run.environment.getEnvironmentPath(),
      apiConnectionFor: (name) => run.environment.getApiConnection(name),
      storageDestinations: () =>
         run.environment.listStorageDestinations?.() ?? [],
   };
}

/**
 * Record the run's gate refusals against their addresses, now that the loop
 * knows which addresses it built (instructed_refused_sibling.spec.ts), so
 * every refused source is reported once, with its own reason. A base and
 * its `extend` share one content address, and the gate decides per source,
 * while `failures` and `entries`, which the control plane reads by address,
 * hold one outcome per address:
 *
 *  - On an address an eligible sibling built, the table stands, its eligible
 *    sources serve it, and the refused one answers live (routing skips a
 *    gated entry point): it is reported in `refusedSources` alone.
 *  - On an address nothing built, one refusal is the address's failure (an
 *    own refusal before one refused only for sharing the table, then by
 *    sourceID), and every other refusal there is in `refusedSources`.
 *  - On an address whose build failed, or that holds another failure, that
 *    failure stands, and every refusal there is in `refusedSources`.
 *
 * None depends on run order.
 */
function settleRefusals(run: InstructedRun): {
   refusalsInFailures: number;
   refusedSources: Record<string, RefusedSource>;
} {
   let refusalsInFailures = 0;
   const refusedSources: Record<string, RefusedSource> = {};
   const unbuilt = new Map<string, PendingRefusal[]>();
   for (const pending of run.pendingRefusals) {
      if (run.builtAddresses.has(pending.failedKey)) {
         refusedSources[pending.refused.sourceID] = pending.refused;
         logger.warn(
            "A refused source shares a table an eligible source built; the table stands and only the refused source answers live",
            {
               packageName: run.owner?.packageName,
               sourceName: pending.failure.sourceName,
               physicalTableName: pending.failure.physicalTableName,
               reason: pending.failure.reason,
            },
         );
         continue;
      }
      const onAddress = unbuilt.get(pending.failedKey);
      if (onAddress) onAddress.push(pending);
      else unbuilt.set(pending.failedKey, [pending]);
   }
   for (const [address, pendings] of unbuilt) {
      const ordered = [...pendings].sort(
         (a, b) =>
            Number(b.own) - Number(a.own) ||
            (a.sourceID < b.sourceID ? -1 : a.sourceID > b.sourceID ? 1 : 0),
      );
      // A failure already on the address (its build's) stands.
      const others = run.failures[address] ? ordered : ordered.slice(1);
      if (!run.failures[address]) {
         refusalsInFailures++;
         run.failures[address] = ordered[0].failure;
         // A refused address has no entry, as a failed build's has none.
         delete run.entries[address];
      }
      for (const other of others) {
         refusedSources[other.refused.sourceID] = other.refused;
      }
   }
   run.pendingRefusals = [];
   return { refusalsInFailures, refusedSources };
}

/** The tables that an input stopped, less those that a source with the same address built. */
const unbuiltInputRefusals = (run: InstructedRun): Map<string, Error> =>
   new Map(
      [...run.inputRefusals].filter(
         ([address]) => !run.builtAddresses.has(address),
      ),
   );

/**
 * The entries a builder of another mechanism reads during the walk
 * (`StoredSoFar`): every carried or built entry, but for an address this
 * run was instructed to build and has not built. Whatever stands there (a
 * seed naming an earlier table, or this run's failure) is a table this run
 * does not stand behind, so a reader of it refuses, as it did when the
 * stored tables settled before any extract was built: a refused, failed or
 * plan-refused source's address then held only its failure. An address an
 * eligible sibling built stays.
 */
function walkVisibleEntries(
   run: InstructedRun,
   instructed: ReadonlySet<string>,
): Record<string, ManifestEntry> {
   const hidden = [...instructed].filter(
      (key) => !run.builtAddresses.has(key) && key in run.entries,
   );
   if (hidden.length === 0) return run.entries;
   const visible = { ...run.entries };
   for (const key of hidden) delete visible[key];
   return visible;
}

/** `SourceFailure.code` of an instruction no planned source resolves to. */
export const INSTRUCTION_UNRESOLVED_CODE: SourceFailureCode =
   "instruction_unresolved";

/**
 * Fail every instruction no source in the run's plan resolved to, so each
 * instructed source ends in `entries` or `failures` and a run never reports
 * success for a source it neither built nor failed. One the plan refused
 * (`refusedAtPlan`) is a refusal with the plan's reason, settled like any
 * other; any other is a failure coded `instruction_unresolved`.
 */
function recordUnresolvedInstructions(
   run: InstructedRun,
   instructions: BuildInstruction[],
   {
      refusedAtPlan,
      leftOutOf,
   }: Pick<InstructedBuildOptions, "refusedAtPlan" | "leftOutOf">,
): void {
   // Several instructions may name one source (the index applies the last
   // for each sourceID and address, and reports the clash): one the index
   // did not apply is that source's, and its outcome is the applied one's.
   const resolved = (i: BuildInstruction | undefined): boolean =>
      i !== undefined && run.resolvedInstructions.has(i);
   // The address's applied instruction stands for an address-only one, or
   // one naming the same source; one naming another source (an extension
   // sharing its base's address) is that source's alone.
   const applied = (instruction: BuildInstruction): boolean => {
      const onAddress = run.index.bySourceEntityId.get(
         instruction.sourceEntityId,
      );
      return (
         resolved(instruction) ||
         (instruction.sourceID !== undefined &&
            resolved(run.index.bySourceID.get(instruction.sourceID))) ||
         ((instruction.sourceID === undefined ||
            onAddress?.sourceID === instruction.sourceID) &&
            resolved(onAddress))
      );
   };
   const pending = new Set(run.pendingRefusals.map((p) => p.failedKey));
   const pendingSources = new Set(run.pendingRefusals.map((p) => p.sourceID));
   for (const instruction of instructions) {
      if (applied(instruction)) continue;
      const key = instruction.sourceEntityId;
      const refused = refusedAtPlan?.(instruction);
      // A source the plan refused is reported with its own reason, beside a
      // table its address's other source built or another source's failure
      // there (settleRefusals, refusedSources).
      if (!refused && run.failures[key]) continue;
      if (
         refused && instruction.sourceID !== undefined
            ? pendingSources.has(refused.sourceID)
            : run.builtAddresses.has(key) || pending.has(key)
      )
         continue;
      const tier = "database";
      if (refused) {
         const reason =
            `'${refused.name}' is not built: the build plan refuses it ` +
            `(${refused.reason}): ${refused.message}`;
         const err = new MaterializationEligibilityError({
            message: reason,
            reason: refused.reason,
         });
         run.refusals.push(err);
         reportSourceRefused(
            {
               kind: buildKindOf(run.compiled, refused.sourceID),
               tier,
               sourceEntityId: key,
               sourceName: refused.name,
            },
            refused.reason,
         );
         run.failedBySourceID.set(refused.sourceID, {
            name: refused.name,
            reason,
            retryable: false,
         });
         run.pendingRefusals.push({
            failedKey: key,
            failure: {
               sourceEntityId: key,
               sourceName: refused.name,
               materializedTableId: instruction.materializedTableId,
               physicalTableName: instruction.physicalTableName,
               reason,
               refused: true,
               refusalReason: refused.reason,
               retryable: false,
            },
            refused,
            sourceID: refused.sourceID,
            own: true,
         });
         pendingSources.add(refused.sourceID);
         continue;
      }
      const without = leftOutOf?.(instruction);
      const reason = without
         ? `The run goes without the file ${without.path}, which declares ` +
           `the source of '${key}' (table ` +
           `'${instruction.physicalTableName}'), so it was not built: ` +
           without.why
         : `No source in the package's build plan resolves the instruction ` +
           `for '${key}' (table '${instruction.physicalTableName}'), so it was ` +
           `not built. Read the package's build plan again and instruct the ` +
           `sources it holds.`;
      run.failedReasons.push(reason);
      reportSourceFailed(
         {
            kind: buildKindOf(run.compiled, instruction.sourceID),
            tier,
            sourceEntityId: key,
            sourceName:
               (instruction.sourceID !== undefined
                  ? (parseSourceID(instruction.sourceID)?.name ??
                    instruction.sourceID)
                  : undefined) ?? key,
            method: "full",
         },
         new Error(reason),
         false,
         false,
      );
      run.failures[key] = {
         sourceEntityId: key,
         materializedTableId: instruction.materializedTableId,
         physicalTableName: instruction.physicalTableName,
         reason,
         code: INSTRUCTION_UNRESOLVED_CODE,
         // The same instruction may do once what the file reads is back.
         retryable: without?.canRetry ?? false,
      };
   }
}

/**
 * A run that built nothing, as the error it throws, carrying the manifest its
 * FAILED record keeps: every source's own failure, a refusal included
 * ({@link settleRefusals}). No entries: a seeded entry names a table an
 * earlier run built, and a failure's deprecated mirror names the previous
 * generation's, so neither belongs to this run, and deleting its record must
 * never drop them.
 */
function failedRunError<
   E extends BuildRunFailedError | MaterializationEligibilityError,
>(
   run: InstructedRun,
   settled: { refusedSources: Record<string, RefusedSource> },
   err: E,
   // The failures of the run's tables of other mechanisms (run_walk.ts).
   others: Record<string, SourceFailure> = {},
): E {
   return withFailedRunManifest(err, {
      failures: { ...run.failures, ...others },
      refusedSources: { ...settled.refusedSources },
   });
}

/**
 * Why `instruction`'s table name cannot be quoted for its source's dialect,
 * or undefined when it can.
 */
function unquotableTargetName(
   persistSource: PersistSource,
   instruction: BuildInstruction,
): string | undefined {
   try {
      TablePath.renderManifest(
         instruction.physicalTableName,
         persistSource.dialectName,
      );
      return undefined;
   } catch (err) {
      if (err instanceof UnquotableIdentifierError) return err.message;
      throw err;
   }
}

/**
 * Record one source's gate refusal on `run`: counted and logged now, held
 * against its address until {@link settleRefusals} knows whether an eligible
 * sibling built that address.
 */
function recordPendingRefusal(
   run: InstructedRun,
   persistSource: PersistSource,
   instruction: BuildInstruction,
   failedKey: string,
   err: MaterializationEligibilityError,
   own: boolean,
): void {
   const reason = errMessage(err);
   run.refusals.push(err);
   reportSourceRefused(
      {
         kind: buildKindOf(run.compiled, persistSource.sourceID),
         tier: "database",
         sourceEntityId: instruction.sourceEntityId,
         sourceName: persistSource.name,
      },
      err.reason,
   );
   run.failedBySourceID.set(persistSource.sourceID, {
      name: persistSource.name,
      reason,
      retryable: false,
   });
   run.pendingRefusals.push({
      failedKey,
      failure: {
         sourceEntityId: failedKey,
         sourceName: persistSource.name,
         materializedTableId: instruction.materializedTableId,
         physicalTableName: instruction.physicalTableName,
         reason,
         // Marks the failure permanent, so a caller that retries failures can
         // tell it from one that may clear.
         refused: true,
         ...(err.reason ? { refusalReason: err.reason } : {}),
         retryable: false,
         connectionName: persistSource.connectionName,
      },
      refused: refusalRecord(
         persistSource,
         err,
         "database",
         run.compiled.tables[persistSource.sourceID]?.modelPath,
         run.compiled.tables[persistSource.sourceID]?.kind,
      ),
      sourceID: persistSource.sourceID,
      own,
   });
}

/**
 * Another planned source on `address` that the database gate refuses, or
 * undefined. Only the sources on that address are gated, once per address per
 * run, so an unrelated source can never fail this build. Any error from the
 * gate refuses, as the bind's collectDatabaseSourceEligibility treats it, so
 * build and serve agree on the address. The first refused source in sourceID
 * order is named, so the reason never depends on run order.
 */
function databaseRefusalOn(
   run: InstructedRun,
   address: string,
   sourceID: string,
): DatabaseRefusal | undefined {
   const { compiled } = run;
   if (!run.sourceIDsByAddress) {
      const byAddress = new Map<string, string[]>();
      for (const [id, { source, target }] of Object.entries(compiled.tables)) {
         let sourceAddress: string;
         try {
            sourceAddress = plannedAddressOf(compiled, id, source, target);
         } catch {
            // No address, so no table it could share.
            continue;
         }
         const ids = byAddress.get(sourceAddress);
         if (ids) ids.push(id);
         else byAddress.set(sourceAddress, [id]);
      }
      run.sourceIDsByAddress = byAddress;
   }
   run.databaseRefusalsByAddress ??= new Map();
   let refusals = run.databaseRefusalsByAddress.get(address);
   if (!refusals) {
      refusals = [];
      const ids = [...(run.sourceIDsByAddress.get(address) ?? [])].sort();
      for (const id of ids) {
         const source = compiled.tables[id]?.source;
         if (!source) continue;
         try {
            assertTierEligible(source, tierGateInputs(compiled));
         } catch (err) {
            if (!(err instanceof MaterializationEligibilityError)) {
               logger.warn(
                  "The database gate could not decide a source; refusing its address, as the bind does",
                  {
                     packageName: run.owner?.packageName,
                     sourceName: source.name,
                     code: errorCodeOf(err),
                  },
               );
            }
            refusals.push({
               sourceID: id,
               name: source.name,
               reason:
                  err instanceof MaterializationEligibilityError
                     ? err.reason
                     : undefined,
               message: errMessage(err),
            });
         }
      }
      run.databaseRefusalsByAddress.set(address, refusals);
   }
   return refusals.find((refusal) => refusal.sourceID !== sourceID);
}

/** The table an instructed build writes, as {@link tableIdentityKey} names it. */
function writtenTableIdentity(
   instruction: BuildInstruction,
   connectionName: string,
): string {
   return placedLeafKey(instructedTable(instruction, connectionName));
}

/**
 * The joined source of `check` as the parent's build reads it, when that is a
 * persisted table, or undefined (the check then runs as compiled, every
 * build). Every condition is evidence, not assumption:
 *
 * - the joined source is itself a persist source of this plan (an
 *   incremental one is read too, but marked `changesInPlace`: its table
 *   changes under one address, so no pass over it is reused);
 * - the run holds a warehouse table for its address on the connection the
 *   check runs on (a table in a storage destination is never read by a
 *   warehouse build);
 * - the parent's build SQL changes when that table is taken out of the
 *   manifest, so the parent's build reads it;
 * - the check, compiled over the same manifest, reads it too (its SQL differs
 *   from the check as planned, which reads the source live).
 *
 * Anything that throws refuses the build (InlinedJoinNotUniqueError): a
 * check that cannot be run over what the build reads is never run over the
 * origin in its place.
 */
async function storedJoinOf(
   run: InstructedRun,
   parent: PersistSource,
   connectionName: string,
   check: InlineUniquenessCheck,
): Promise<StoredJoin | undefined> {
   try {
      const { compiled } = run;
      const compile = compiled.keyCheckCompilers?.get(
         keyCheckCompilerKey(parent.sourceID, check.queryName),
      );
      const joined = compiled.tables[check.joinedSourceID];
      if (!compile || !joined || !check.sql) return undefined;
      const changesInPlace =
         run.incremental?.declarations[check.joinedSourceID] !== undefined;
      const address = plannedAddressOf(
         compiled,
         check.joinedSourceID,
         joined.source,
         joined.target,
      );
      const entry = run.entries[address];
      if (
         !entry?.physicalTableName ||
         entryDestination(entry) ||
         entry.connectionName !== connectionName
      ) {
         return undefined;
      }
      const pin = pinBuild(run.entries, run.planFacts);
      if (
         pin.resolve(address)?.state !== "bind" ||
         !(address in run.manifest.buildManifest.entries)
      ) {
         return undefined;
      }
      // Each also under the compiler's own keys, which it looks tables up
      // by; a key the parent reads holds only its own upstream's table.
      const { reachedIds } = persistedReach(
         parent,
         run.environment,
         run.planFacts,
      );
      const quoted = { ...run.manifest.buildManifest, strict: false };
      const withTable = pin.compilerManifest(quoted, reachedIds);
      const withoutTable = pin.compilerManifest(quoted, reachedIds, {
         unbind: [address],
      });
      const target = compiled.tables[parent.sourceID]?.target;
      if (
         buildSQLOf(parent, withTable, target) ===
         buildSQLOf(parent, withoutTable, target)
      ) {
         return undefined;
      }
      const sql = await compile(withTable, compiled.connectionDigests);
      if (sql === check.sql) return undefined;
      return {
         sql,
         address,
         table: tableIdentityKey(
            "connection",
            connectionName,
            entry.physicalTableName,
         ),
         physicalTable: entry.physicalTableName,
         ...(changesInPlace ? { changesInPlace: true as const } : {}),
      };
   } catch (err) {
      // Fails closed: the check over the origin beside a build over the
      // stored table would judge other rows.
      logger.warn(
         "Inline uniqueness check: the joined stored table could not be checked; the build is refused",
         { sourceName: parent.name, join: check.join, code: errorCodeOf(err) },
      );
      throw new InlinedJoinNotUniqueError(
         parent.name,
         check.join,
         check.keyColumns,
         false,
         check.pairLevel,
         true,
      );
   }
}

/**
 * The key checks of a rollup just built, recorded against the table written:
 * its own (a join_one keyed on its grain) and its base's
 * primary key, both over the base's rows on the source's own connection, the
 * rows a build from the author's definition groups; the key of each join_one
 * its grain reads, over the joined source's rows there as they are when the
 * check runs (a separate query, so a change since the build is read, not the
 * build's join); and the primary key of
 * each query source that reads a database rollup through a join_many on it.
 *
 * A build that stacked on a stored upstream (`upstreamReuse: "reused"`)
 * grouped that table's rows instead, which a check over the base's own rows
 * may not describe (a rebuild of the rollup alone, over a parent carried from
 * an earlier run, whose stored rows predate a duplicate). The checks over the
 * base are then not run: no verdict, so the join branch reads the key as unknown
 * and declines (`COUNT_SEMANTICS`) rather than trust another set of rows.
 */
export async function checkRollupKeys(
   compiled: RunPlan,
   persistSource: Pick<PersistSource, "sourceID" | "name">,
   entry: Pick<ManifestEntry, "upstreamReuse">,
   connection: MalloyConnection,
   connectionName: string,
   /** A sourceID as a contract key names it; absent, no `parent:` key is recorded. */
   relative: ((sourceID: string) => string) | undefined,
): Promise<Record<string, ContractKeyCheck>> {
   const { sourceID } = persistSource;
   // Which checks run: the one list the simulated build predicts from.
   const checks = rollupKeyChecksRun(compiled, sourceID, {
      connectionName,
      ...(entry.upstreamReuse ? { upstreamReuse: entry.upstreamReuse } : {}),
   });
   const own = checks.own;
   const skipped = own ? undefined : rollupKeyCheckOf(compiled, sourceID);
   if (skipped && entry.upstreamReuse === "reused") {
      logger.info(
         "A #(rollup) rollup was built over a stored upstream, so its key check over the base's rows is not run; queries through its join_one that need the key unique are answered live",
         { rollup: persistSource.name, keyColumn: skipped.keyColumn },
      );
   }
   const keys: Record<string, ContractKeyCheck> = {};
   if (own) {
      const record = await checkKeyAndWarn(
         "rollup",
         () => DATABASE.checkKey({ connection }, own),
         {
            notRun:
               "A #(rollup) rollup's key check did not run; queries through its join_one that need the key unique are answered live",
            notUnique:
               "A #(rollup) rollup's base holds its join_one key more than once; queries that read that join_one beside other aggregates are answered live",
         },
         { rollup: persistSource.name, keyColumn: own.keyColumn },
      );
      // A check that could not run is recorded unverified, read as not
      // passed: the table is not rebuilt again only to run it.
      keys[contractKeyName("rollup", "", own.keyColumn)] = record
         ? { unique: record.unique, level: "rollup" }
         : { unique: false, unverified: true, level: "rollup" };
   }
   for (const check of checks.grainJoins) {
      const record = await checkKeyAndWarn(
         "grain_join",
         () => runGrainJoinKeyCheck(check, connection),
         {
            notRun:
               "A #(rollup) rollup's grain join key check did not run; queries that read nothing through the join are answered live",
            notUnique:
               "A source joined by a #(rollup) rollup's grain holds the join's key more than once; queries that read nothing through the join are answered live",
         },
         {
            rollup: persistSource.name,
            join: check.join,
            keyColumn: check.keyColumn,
         },
      );
      keys[contractKeyName("grain_join", check.join, check.keyColumn)] = record
         ? { unique: record.unique, level: "grain_join" }
         : { unique: false, unverified: true, level: "grain_join" };
   }
   const parents = await checkParentKeys(
      checks.parents,
      connection,
      persistSource.name,
   );
   for (const { check, record } of parents) {
      const subject = relative?.(check.sourceID);
      if (!subject) continue;
      keys[contractKeyName("parent", subject, check.keyColumn)] = {
         unique: record.unique,
         level: "parent",
      };
   }
   return keys;
}

/**
 * Run each query source's primary key check of a built rollup, on the
 * rollup's connection, and say what each found, recorded beside the rollup
 * on an auto-run. A check on another connection, or one that does not run,
 * finds nothing: the join-to-rollup branch then reads that source's key as
 * unknown and declines.
 */
async function checkParentKeys(
   checks: readonly ParentKeyCheck[],
   connection: MalloyConnection,
   rollupName: string,
): Promise<{ check: ParentKeyCheck; record: KeyCheckRecord }[]> {
   const found: { check: ParentKeyCheck; record: KeyCheckRecord }[] = [];
   for (const check of checks) {
      const record = await checkKeyAndWarn(
         "parent",
         () => DATABASE.checkKey({ connection }, check),
         {
            notRun:
               "A query source's primary key check did not run; its queries through a #(rollup) rollup read as a join_many are answered live",
            notUnique:
               "A query source holds its primary key more than once or NULL; its queries through a #(rollup) rollup read as a join_many are answered live",
         },
         {
            rollup: rollupName,
            source: check.sourceID,
            keyColumn: check.keyColumn,
         },
      );
      if (record) found.push({ check, record });
   }
   return found;
}

/** One leaf key check of a built pair table, and what it found (undefined: it did not run). */
interface PairLeafCheck {
   check: ReturnType<typeof pairLeafKeyChecksOf>[number];
   record: KeyCheckRecord | undefined;
}

/**
 * Run each leaf key check of a built pair table on the source's connection,
 * on every build (auto-run or a host's): the leaf's key unique and never
 * NULL over the leaf source's rows. What each found is recorded in the
 * table's contract (`ColumnContract.keys`), which a view built over the
 * pair table needs passed. A check that does not run records nothing.
 * Never fails the build.
 */
async function runPairLeafKeyChecks(
   checks: ReturnType<typeof pairLeafKeyChecksOf>,
   connection: MalloyConnection,
   sourceName: string,
): Promise<PairLeafCheck[]> {
   const out: PairLeafCheck[] = [];
   for (const check of checks) {
      const logContext = { source: sourceName, keyColumn: check.keyColumn };
      let record: KeyCheckRecord | undefined;
      try {
         record = await DATABASE.checkKey({ connection }, check);
      } catch (err) {
         logger.warn(
            "A pair table's leaf key check did not run; counts through its inlined join_many are answered live, and a view over it is not built",
            { ...logContext, code: errorCodeOf(err) },
         );
      }
      recordKeyCheck(
         "pair_leaf",
         !record ? "not_run" : record.unique ? "unique" : "not_unique",
      );
      if (record && !record.unique) {
         logger.warn(
            "An inlined join_many's joined source holds its primary key more than once or NULL; counts through it are answered live, and a view over it is not built",
            logContext,
         );
      }
      out.push({ check, record });
   }
   return out;
}

/**
 * `entry` with its leaf key checks in its contract's `keys`. Each leaf key
 * the plan declares (`declared`) whose check did not run (it threw, or was
 * never compiled) is recorded `unverified`: never read as passed, so nothing
 * builds over the table, but recorded under the key the table was built
 * with, so a later run does not take it for a moved key. A later standalone
 * run rebuilds the table once to run the check again (`rebuiltInFull` in
 * run_instructions.ts); `rebuiltToVerify` is set on the build that is that
 * rebuild, whose checks still unable to run are recorded so, and the table
 * is not rebuilt for them again.
 */
export function withLeafKeys(
   entry: ManifestEntry,
   leafChecks: readonly PairLeafCheck[],
   declared: readonly string[] = [],
   rebuiltToVerify = false,
): ManifestEntry {
   const contract = parseContract(entry.contract);
   // Unlike withContractKeys, a run whose leaf checks all failed to run still
   // writes the parsed contract back.
   if (!contract || (leafChecks.length === 0 && declared.length === 0)) {
      return entry;
   }
   const keys: Record<string, ContractKeyCheck> = {};
   for (const key of declared) {
      keys[key] = {
         unique: false,
         level: "leaf",
         unverified: true,
         ...(rebuiltToVerify ? { rebuiltToVerify: true } : {}),
      };
   }
   for (const { check, record } of leafChecks) {
      if (record) {
         keys[check.contractKey] = { unique: record.unique, level: "leaf" };
      }
   }
   return entryWithKeys(entry, contract, keys);
}

/**
 * Run one key check, warn when it did not run or found the key repeated, and
 * return what it found, for the table's contract. A check that does not
 * run, or throws, reads as unknown: it warns, returns
 * nothing, and never fails the build.
 */
export async function checkKeyAndWarn(
   kind: KeyCheckKind,
   runCheck: () => Promise<KeyCheckRecord | undefined>,
   messages: { notRun: string; notUnique: string },
   logContext: Record<string, unknown>,
): Promise<KeyCheckRecord | undefined> {
   let record: KeyCheckRecord | undefined;
   try {
      record = await runCheck();
   } catch (err) {
      recordKeyCheck(kind, "not_run");
      logger.warn(messages.notRun, { ...logContext, code: errorCodeOf(err) });
      return undefined;
   }
   if (!record) {
      recordKeyCheck(kind, "not_run");
      logger.warn(messages.notRun, logContext);
      return undefined;
   }
   recordKeyCheck(kind, record.unique ? "unique" : "not_unique");
   if (!record.unique) logger.warn(messages.notUnique, logContext);
   return record;
}

/**
 * Whether a rollup with a declared window may read its base's table: the
 * base was built in this run, or its data anchor is known and inside the
 * rollup's window at the run's start. A table of unknown age is never read
 * as if it were new; the rollup builds from the warehouse instead. A rollup
 * that declares no window reads any current table of its base.
 */
function baseFreshEnough(
   run: InstructedRun,
   rollupAddress: string,
   baseAddress: string,
   baseEntry: ManifestEntry,
): boolean {
   const freshness = run.freshness;
   if (freshness === undefined || run.builtAddresses.has(baseAddress)) {
      return true;
   }
   return !pastDeclaredWindow(
      baseEntry,
      { freshnessWindowSeconds: freshness.windowSecondsAt(rollupAddress) },
      freshness.at,
   );
}

/**
 * Why a rollup the plan built over its base's table cannot read the table
 * the run holds for it, or undefined when it can: none is built in this run
 * or carried into it, it is not a warehouse table the build may read
 * (`resolveUpstream`), or, with a declared window, it is of
 * unknown age or past it ({@link baseFreshEnough}). A host's reference that
 * is not current is refused as the host's (HostSuppliedWrongTierError).
 */
function rollupBaseUnusable(
   run: InstructedRun,
   gated: Pick<GatedSource, "sourceEntityId">,
   names: { sourceName: string; baseName: string },
   baseAddress: string,
   baseEntry: ManifestEntry | undefined,
): string | undefined {
   const { sourceName, baseName } = names;
   if (!baseEntry?.physicalTableName) {
      return "no table of it is built in this run or carried into it";
   }
   // A base entry that does not prove its connection is never read.
   refuseUnprovenUpstreams(
      sourceName,
      [{ name: baseName, sourceID: baseAddress }],
      { [baseAddress]: baseEntry },
      {
         ...run.planFacts,
         addressBySourceId: { [baseAddress]: baseAddress },
      },
   );
   // The base's entry, resolved once for this build.
   const resolution = resolveUpstream(baseAddress, baseEntry, run.planFacts);
   if (resolution.state === "refused") {
      // A host's reference the build cannot use: the host must change it.
      if (
         run.planFacts.hostInstructed &&
         !run.builtAddresses.has(baseAddress)
      ) {
         throw new HostSuppliedWrongTierError(sourceName, [
            {
               name: baseName,
               detail: unusableEntryDetail(
                  baseName,
                  baseAddress,
                  baseEntry,
                  resolution,
                  run.planFacts,
               ),
            },
         ]);
      }
      return (
         `its table ${baseEntry.physicalTableName} is ` +
         (entryDestination(baseEntry)
            ? `in destination '${entryDestination(baseEntry)}'`
            : `in its warehouse`) +
         `, not where the plan builds over it`
      );
   }
   if (!baseFreshEnough(run, gated.sourceEntityId, baseAddress, baseEntry)) {
      return (
         `its table ${baseEntry.physicalTableName} is of unknown age or ` +
         `past the rollup's freshness window`
      );
   }
   return undefined;
}

/**
 * The refusal of a rollup the plan built over its base's table, when the
 * run holds no table of the base it can read: a missing upstream, which
 * inherits the base's own failure when the base failed in this run
 * (classifySourceFailure).
 */
function refusedRollupBase(
   sourceName: string,
   baseName: string,
   detail: string,
): ChainedUpstreamMissingError {
   return new ChainedUpstreamMissingError(
      [baseName],
      `persisted upstream of '${sourceName}': '${baseName}' — ${detail}; ` +
         `a rollup is built over its base's table or not at all, never by ` +
         `recomputing its base from raw`,
      [{ name: baseName, detail }],
   );
}

/**
 * The source a persisted view or named query builds from when the plan
 * decided it builds over its upstreams' warehouse tables: its build source
 * compiled over them, proven at plan time to build the planned table
 * (over_stored_proof.ts). Its build runs in the warehouse and reads each
 * upstream's table through the build manifest as any chained build does, so
 * a moved, missing or unusable upstream takes the ordinary chained path,
 * which refuses it. Undefined when the plan did not
 * decide so: it builds from its definition.
 */
function overStoredUpstreamSource(
   run: InstructedRun,
   persistSource: PersistSource,
): PersistSource | undefined {
   return run.compiled.tables[persistSource.sourceID]?.kind === "view"
      ? overStoredSource(run.compiled, persistSource.sourceID)
      : undefined;
}

/**
 * Refuse a build over a pair table read with its join put back
 * ({@link pairLeafReliance}: a view or query re-rooted onto one, an
 * extension table over a pair parent) unless the pair table's current entry
 * in the run records each leaf key check it relies on as passed
 * ({@link assertPairLeafKeysPassed}). A parent whose bound contract the plan
 * found failing (`unusableUpstream`) is judged by it only when this run did
 * not rebuild the parent's table: the extension is then refused
 * (`upstream_table_unusable`), never attempted, so that table never fails it
 * twice. A parent rebuilt in this run is judged by its fresh contract
 * instead.
 */
function assertPairLeafKeys(
   run: InstructedRun,
   persistSource: PersistSource,
): void {
   const { compiled } = run;
   const table = compiled.tables[persistSource.sourceID];
   for (const upstream of pairLeafReliance(
      compiled.tables,
      persistSource.sourceID,
   )) {
      const plan =
         upstream.sourceID === undefined
            ? undefined
            : compiled.tables[upstream.sourceID];
      let entry: ManifestEntry | undefined;
      if (plan) {
         try {
            entry =
               run.entries[
                  plannedAddressOf(
                     compiled,
                     upstream.sourceID!,
                     plan.source,
                     plan.target,
                  )
               ];
         } catch {
            entry = undefined;
         }
      }
      if (
         upstream.parent &&
         table?.unusableUpstream &&
         table.unusableUnlessParentRebuilt &&
         !(entry && run.builtAddresses.has(entry.sourceEntityId))
      ) {
         throw new MaterializationEligibilityError({
            reason: "upstream_table_unusable",
            message:
               `'${persistSource.name}' is not built: ${table.unusableUpstream}; ` +
               `a downstream is never built by recomputing its upstreams from raw`,
         });
      }
      assertPairLeafKeysPassed(
         persistSource.name,
         upstream.name,
         upstream.leafKeys,
         entry,
      );
   }
}

/**
 * The source a rollup builds from when this run holds its base's
 * table: the rollup compiled over that table (rollup_compile.ts), so its
 * build reads the table rather than the warehouse, through the build
 * manifest as any chained build does. Only when every one of these holds,
 * otherwise undefined and the rollup builds from the warehouse as planned:
 *
 *  - its base is a `#@ persist` source or a `#(materialize)` plain table
 *    (the plan offers the compile only then);
 *  - the run's entries hold the base's table at the address the plan gives
 *    it, built this run or carried under the reuse rules, a current
 *    warehouse table. The database gate refused nothing on
 *    that address, or it would not be built or carried, and a table's rows
 *    do not depend on any gate: each is applied when a query reads it;
 *  - with a declared window, the base's table is new enough
 *    ({@link baseFreshEnough}), whoever instructed the run;
 *  - a table this run did not build holds the columns its build recorded
 *    (`movedSinceBuild`);
 *  - the plan proved its compile over the base's table builds the planned
 *    table (over_stored_proof.ts), and recorded it (`overStoredBase`).
 *
 * Each of these holds for every base table its compile re-roots (a base
 * that joins several stored sources reads each one's). Records them as what
 * the rollup read, for its freshness anchor.
 */
async function overStoredBaseSource(
   run: InstructedRun,
   persistSource: PersistSource,
   gated: Pick<GatedSource, "instruction" | "sourceEntityId">,
   /** The rollup's connection, which its build reads the base's table on. */
   connection: MalloyConnection,
): Promise<PersistSource | undefined> {
   const { compiled } = run;
   const table = compiled.tables[persistSource.sourceID];
   if (table?.kind !== "rollup" || !table.overStoredBase) return undefined;
   // The tables it reads: its base's, those of the `#(materialize)` sources
   // its base extends or joins, which its compile re-roots, or that of the
   // `#@ persist` source a base that only inherits it is a chain over (its
   // upstream).
   const over = table.overStoredBase;
   const baseIDs = rollupStoredBaseIDs(compiled, persistSource.sourceID);
   if (!baseIDs) return undefined;
   const addresses: string[] = [];
   for (const baseID of baseIDs) {
      const address = await readableRollupBase(
         run,
         persistSource,
         gated,
         connection,
         baseID,
      );
      // The plan built it over this base's table: one this run cannot
      // address (withheld, or no stored table) refuses the rollup, never a
      // build from the warehouse.
      if (address === undefined) {
         throw refusedRollupBase(
            persistSource.name,
            compiled.tables[baseID]?.source.name ??
               parseSourceID(baseID)?.name ??
               baseID,
            "its table has no address this run can read",
         );
      }
      addresses.push(address);
   }
   (run.readFrom ??= new Map()).set(gated.sourceEntityId, addresses);
   return over.source;
}

/**
 * The address of the table `baseID`, one upstream a rollup over stored
 * tables reads ({@link overStoredBaseSource}), once it qualifies; throws
 * when the table cannot be read, and undefined when `baseID` is no table.
 */
async function readableRollupBase(
   run: InstructedRun,
   persistSource: PersistSource,
   gated: Pick<GatedSource, "instruction" | "sourceEntityId">,
   connection: MalloyConnection,
   baseID: string,
): Promise<string | undefined> {
   const { compiled } = run;
   const table = compiled.tables[persistSource.sourceID];
   if (table?.kind !== "rollup") return undefined;
   const base = compiled.tables[baseID];
   if (!base || (base.kind !== "persist" && base.kind !== "materialize")) {
      return undefined;
   }
   let baseAddress: string;
   try {
      baseAddress = plannedAddressOf(
         compiled,
         baseID,
         base.source,
         base.target,
      );
   } catch {
      return undefined;
   }
   const baseName = base.source.name;
   const baseEntry = run.entries[baseAddress];
   // Warnings name the rollup and the source whose build wrote the table,
   // never the generated sources the rollup's build compiles.
   const label = rollupLabel(table.rollup);
   const tableOwner = baseEntry?.sourceName ?? baseName;
   const unusable = rollupBaseUnusable(
      run,
      gated,
      { sourceName: persistSource.name, baseName },
      baseAddress,
      baseEntry,
   );
   if (unusable !== undefined) {
      throw refusedRollupBase(persistSource.name, baseName, unusable);
   }
   // A table altered in its warehouse since its build (a column retyped or
   // dropped) is not the base's rows: refused, and the table handed to the
   // drift handler, which reads it again; a standalone run then rebuilds it.
   const move = run.builtAddresses.has(baseAddress)
      ? undefined
      : (
           await movedSinceBuild(
              new Map([[baseAddress, baseEntry!]]),
              connection,
           )
        ).get(baseAddress);
   if (move?.kind === "types_unrecorded" && run.planFacts.hostInstructed) {
      noteUntypedReference(label, tableOwner, "rollup");
   } else if (move) {
      run.environment.reportIncompatible?.([baseAddress]);
      throw new SchemaIncompatibleError(
         `${label} was not built: persisted upstream ` +
            `'${tableOwner}' was not read from its table, since ${move.reason}, ` +
            `and a rollup is never built by recomputing its base from raw. ` +
            `The package reads its tables and derives its plan again.`,
         [baseAddress],
      );
   }
   return baseAddress;
}

/**
 * `entry` with the generation its instruction named, written back as it
 * came. An entry's generation is the build that last wrote its table, so a
 * refresh that applied nothing (`refresh: "none"`) keeps the generation it
 * carries, that build's; one whose bound entry did not prove that build
 * takes the instruction's, a build of its own to every reader (a rebuild,
 * never a wrong row). An instruction without one writes an entry without
 * one.
 */
export function withInstructedGeneration(
   entry: ManifestEntry,
   instruction: Pick<BuildInstruction, "generation">,
): ManifestEntry {
   if (entry.refresh === "none" && isGeneration(entry.generation)) {
      return entry;
   }
   return instruction.generation !== undefined
      ? { ...entry, generation: instruction.generation }
      : entry;
}

/**
 * A built entry with its provenance: `builtAt`, now (when it finished, never
 * which build it is: that is its generation), `builtAddress`, the
 * content address it was built at (a bind declines it filed under any other,
 * `address_moved`), with the scheme it was computed under
 * (`addressScheme`), in `builtTargetTag` the `targetTag` of the connection
 * it was built on, and in `builtFrom` each
 * stored table a build read that its SQL did not already name (a rollup
 * built over its base's table, `readFrom`).
 */
function withBuiltProvenance(
   run: InstructedRun,
   address: string,
   entry: ManifestEntry,
   connection: MalloyConnection,
): ManifestEntry {
   const builtFrom = [...(entry.builtFrom ?? [])];
   for (const upstream of run.readFrom?.get(address) ?? []) {
      if (builtFrom.some((b) => b.sourceEntityId === upstream)) continue;
      const read = run.entries[upstream];
      if (!read?.physicalTableName) continue;
      builtFrom.push({
         sourceEntityId: upstream,
         physicalTableName: read.physicalTableName,
         ...(entryDestination(read)
            ? { storageDestinationName: entryDestination(read) }
            : {}),
         ...(read.builtAt ? { builtAt: read.builtAt } : {}),
         ...(isGeneration(read.generation)
            ? { generation: read.generation }
            : {}),
         ...(read.ledger ? { coveredThrough: read.ledger.coveredThrough } : {}),
      });
   }
   const { builtFrom: _unset, ...rest } = entry;
   // An entry taken from an earlier build's record keeps what that build
   // wrote. One read back from its table's stamp has no such record, and its
   // table was found through this connection.
   const isRecorded =
      (entry.reused === ALREADY_BUILT || entry.reused === RESUMED) &&
      !run.readBackAddresses?.has(address);
   const targetTag = isRecorded ? undefined : targetTagOf(connection);
   return {
      ...rest,
      ...(targetTag !== undefined ? { builtTargetTag: targetTag } : {}),
      // An entry a re-sent instruction, or a resume, did not build keeps
      // when its build finished.
      builtAt:
         (entry.reused === ALREADY_BUILT || entry.reused === RESUMED) &&
         entry.builtAt
            ? entry.builtAt
            : new Date().toISOString(),
      builtAddress: address,
      addressScheme: STORED_ADDRESS_SCHEME,
      ...(builtFrom.length > 0 ? { builtFrom } : {}),
   };
}

/**
 * A rollup's entry with `upstreamReuse` saying what its build read: `reused`
 * when it built from its base's stored table ({@link overStoredBaseSource}),
 * and absent when the plan built it from the warehouse. Its build source
 * names the base only in the author's text, which the classification reads,
 * so the classification alone would say `reused` either way, and the key
 * checks over the base's rows (checkRollupKeys) would be skipped for a build
 * that grouped exactly those rows. Any other entry is returned as built.
 */
function withRollupUpstreamReuse(
   run: InstructedRun,
   persistSource: PersistSource,
   address: string,
   entry: ManifestEntry,
): ManifestEntry {
   if (run.compiled.tables[persistSource.sourceID]?.kind !== "rollup") {
      return entry;
   }
   const { upstreamReuse: _reuse, ...rest } = entry;
   return run.readFrom?.has(address)
      ? { ...rest, upstreamReuse: "reused" }
      : rest;
}

/**
 * A rollup's build options: that it is one, and the name its warnings give
 * it ({@link rollupLabel}).
 */
function rollupOptions(
   table: InstructedRun["compiled"]["tables"][string] | undefined,
): { rollup?: true; presentedName?: string } {
   return table?.kind === "rollup"
      ? { rollup: true, presentedName: rollupLabel(table.rollup) }
      : {};
}

/**
 * What a built entry says beyond the build itself; an entry answered
 * "already built" says it too.
 */
function decoratedEntry(
   compiled: InstructedRun["compiled"],
   persistSource: PersistSource,
   built: ManifestEntry,
): ManifestEntry {
   // A manifest travels without its build plan, so this is the only
   // signal that a table belongs to a rollup in no model file; served
   // as an ordinary binding it would be silently dropped.
   if (compiled.tables[persistSource.sourceID]?.rollup) {
      built = { ...built, origin: "rollup" as const };
   }
   // The upstream tables' column types its address folds in, so a host
   // keeps what each table was built from.
   const upstreamSchemas = upstreamSchemasOfSource(
      persistSource,
      compiled.upstreamSchemas,
   );
   if (upstreamSchemas) built = { ...built, upstreamSchemas };
   return built;
}

/**
 * Whether a re-sent instruction names a build that already happened: its
 * entry when it does, which this run's downstreams then read as a table
 * built now, under the quoted path a build's CREATE uses; `reseed` when an
 * incremental table only its stamp proves is to be rebuilt in full.
 */
async function resendProof(
   run: InstructedRun,
   persistSource: PersistSource,
   instruction: BuildInstruction,
   sourceEntityId: string,
   connection: MalloyConnection,
   checkpoint: ReturnType<typeof checkpointOf>,
): ReturnType<typeof alreadyBuilt> {
   const proof = await alreadyBuilt({
      instruction,
      address: sourceEntityId,
      persistSource,
      connection,
      ...resendSeams(run, checkpoint),
      incremental:
         sourceIncrementalRefresh(run.incremental, persistSource, {
            physicalTableName: instruction.physicalTableName,
            sourceEntityId,
         }) !== undefined,
      upstreamBuilt: upstreamBuiltThisRun(
         run,
         persistSource.sourceID,
         sourceEntityId,
      ),
   });
   if (proof && "entry" in proof) {
      run.manifest.update(sourceEntityId, {
         tableName: TablePath.renderManifest(
            instruction.physicalTableName,
            persistSource.dialectName,
         ),
      });
   }
   return proof;
}
