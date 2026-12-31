// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What one instructed run reads and records ({@link InstructedRun}): its fixed
 * inputs and the per-source outcomes its build loop accumulates. Also the
 * instruction lookup ({@link indexInstructions}, {@link resolveInstruction}),
 * the refusals made before anything is written
 * ({@link assertNoTableCollisions}), and {@link recordInstructedBuildFailure}. Read by the materialization
 * service, the instructed build and run instructions.
 *
 * Writes nothing outside the run object; logs and counts instructions that
 * give one content address two tables, and logs two definitions on one table.
 * The checks throw before any table is touched.
 */

import type { RunTargets } from "./target_checkpoints";
import type { FileLeftOut } from "../domain/build_file";
import type { WriteTarget } from "../domain/serving_line";
import type { ResumedTargets } from "./run_resume";
import type { Manifest, PersistSource } from "@malloydata/malloy";
import {
   MaterializationEligibilityError,
   TableOwnershipError,
   ContractCaptureFailedError,
   DefinitionChangedError,
   SchemaIncompatibleError,
   UpstreamConnectionUnprovenError,
   CutSwapUnsettledError,
   FenceStaleError,
} from "../../../errors";
import type { MaterializationPackage } from "../host";
import { logger } from "../../../logger";
import type {
   BuildKind,
   BuildMethod,
   BuildTier,
   EligibilityRefusalReason,
} from "../../../materialization_metrics";
import {
   recordSharedAddressInstructions,
   recordTableCollision,
} from "./run_telemetry";
import type {
   BuildInstruction,
   ManifestEntry,
   RefusedSource,
   SourceFailure,
} from "../domain/types";
import { errMessage } from "../../../utils";
import { withheldFatalMessage } from "../../../duckdb_fatal";
import { redactSecrets } from "../../../redaction";
import { addressSQL, plannedAddressOf, type RunPlan } from "./run_plan";
import { sourcesInBuildOrder } from "../domain/compiled_build_plan";
import {
   classifySourceFailure,
   strictMissReason,
   failedUpstreamsOf,
   type FailedUpstream,
   brokerRefusalFields,
   refusedInputFields,
} from "./build_failure_class";
import { redactConnectionSecrets } from "./connection_redaction";
import { managedWriteConfigs } from "./managed_build";
import {
   type BuildEnvironment,
   type ChainedPlanFacts,
} from "./build_upstreams";
import { type BuildQueryMetadata } from "./build_query_tag";
import type { IncrementalRunContext } from "./incremental_build";
import { MergeKeyNullError } from "./incremental_apply";
import type { UniquenessLedger } from "./inline_uniqueness";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { tableNameParts, tableNamesMeet } from "../domain/table_name";
import {
   isPersistedResultSourceID,
   originOfTable,
} from "../domain/table_plans";
import { tableNamesFoldCase } from "../domain/storage_table_path";
import { reportSourceFailed } from "./run_telemetry";
import type { MechanismBuilder } from "./run_walk";
import type { BuildRefusal } from "../host";

/** One instructed run: what `InstructedBuild.run` reads. */
export interface InstructedBuildOptions {
   compiled: RunPlan;
   /**
    * The declared freshness window of each table, by address, at the run's
    * start: a rollup reads its base's stored table only when that table is
    * inside the rollup's window then (instructed_build.ts). Absent, no
    * window is declared anywhere.
    */
   freshness?: {
      windowSecondsAt(sourceEntityId: string): number | undefined;
      at: Date;
   };
   environment: BuildEnvironment;
   instructions: BuildInstruction[];
   seedEntries: Record<string, ManifestEntry>;
   signal: AbortSignal;
   /** The package the run builds, for its table marks and its logs. */
   owner?: { environmentId: string; packageName: string };
   buildMetadata?: BuildQueryMetadata;
   /** Undefined leaves every source on the full-rebuild path. */
   incremental?: IncrementalRunContext;
   /**
    * Auto-run refusals, named in the error of a run whose every instructed
    * source failed so it accounts for every unbuilt source.
    */
   priorRefusals?: RefusedSource[];
   /**
    * The sources auto-run already cleared (see deriveSelfInstructions); a
    * listed source is not asserted again.
    */
   clearedTiers?: ReadonlyMap<string, EligibilityTier>;
   /**
    * The plan's own refusal of an instructed source the run's plan holds no
    * table for: the plan refused it (for example `upstream_table_unusable`,
    * judged against an upstream table the package had bound), so the build
    * loop never meets it. Its failure carries this refusal. An instruction
    * that matches no planned source and no refusal fails as
    * `instruction_unresolved`; none is dropped.
    */
   refusedAtPlan?: (instruction: BuildInstruction) => RefusedSource | undefined;
   /** The file that declares the instruction's source, where the run goes without it. */
   leftOutOf?: (instruction: BuildInstruction) => FileLeftOut | undefined;
   /** Why the source's inputs are refused, as the run found them (`MaterializationPackage.buildRefusal`). */
   buildRefusal?: (source: PersistSource) => BuildRefusal;
   /** `MaterializationPackage.buildRefusal`, asked before a built table replaces the served one. */
   buildRefusalNow?: MaterializationPackage["buildRefusal"];
   /**
    * The host instructed this run (orchestrated): a host-supplied upstream
    * entry the build cannot use is refused, not recomputed (see
    * ChainedPlanFacts.hostInstructed).
    */
   hostInstructed?: boolean;
   /**
    * Auto-run only: the pair tables this run rebuilds to run a leaf key
    * check their last build could not run, by content address
    * (deriveSelfInstructions). A check such a rebuild still cannot run is
    * recorded `rebuiltToVerify`, so the table is not rebuilt for it again.
    */
   rebuiltToVerify?: ReadonlySet<string>;
   /**
    * The run's record of each table it builds (target_checkpoints.ts).
    * Absent: nothing is recorded.
    */
   targets?: RunTargets;
   /**
    * A resume's run only: the tables the run it resumes swapped into place,
    * kept rather than built (run_resume.ts).
    */
   resumed?: ResumedTargets;
   /**
    * A resume's run only: record, on the run, that it writes a table it did
    * not keep at the generation it moved to, one past the one the run it
    * resumes swapped in (run_resume.ts, generationPastResumed). Its write
    * record named the generation it was given, and a later run mints past
    * every generation a write record names. Awaited before the build.
    */
   recordResumeMove?: (record: WriteTarget) => Promise<void>;
   /**
    * Whether a committed manifest names a build (Reclaimer.committedBuildOf):
    * what a re-send settling a swap another runner cut short asks.
    */
   committedBuild?: (build: {
      physicalTableName: string;
      address: string;
      generation: number;
      run?: string;
   }) => Promise<boolean | "unknown">;
   /**
    * Auto-run only: the inline uniqueness checks' passes, read from the run
    * before and recorded for the run after (inline_uniqueness.ts). Undefined
    * runs every check as compiled.
    */
   uniqueness?: UniquenessLedger;
   /**
    * The package's runs, from its own records: what tells a table at a
    * `name=` this package wrote from anyone else's (table_ownership.ts).
    * Absent: no such table is ever recognized, and every one refuses.
    */
   packageRuns?: () => Promise<Materialization[]>;
   /**
    * Told each instruction whose build is about to write its table, before
    * the build starts, and whether the author chose its name (`name=`): a
    * run cancelled because its package is retiring gives back the tables
    * these builds may have written (Reclaimer.reclaimRetiredRunTables).
    */
   onBuildStarted?: (
      instruction: BuildInstruction,
      authorNamed: boolean,
   ) => void;
   /**
    * The builders of the run's tables of other mechanisms (an extract's
    * generations, run_walk.ts), each made over a view of the stored tables
    * this run has built so far: one walk orders every table after every
    * table it reads, whatever its kind. Their entries and failures join
    * the run's. Absent: the run builds its stored tables alone.
    */
   otherBuilders?: (stored: StoredSoFar) => readonly MechanismBuilder[];
}

/**
 * The stored tables an instructed run has built or carried so far, read
 * live by a builder of another mechanism while the walk runs.
 */
export interface StoredSoFar {
   /** Each carried or built entry, by `sourceEntityId`. */
   entries(): Readonly<Record<string, ManifestEntry>>;
   /** See {@link InstructedRun.readFrom}. */
   readFrom(): ReadonlyMap<string, readonly string[]> | undefined;
   /** {@link InstructedRun.inputRefusals}, of the tables this run has not built. */
   inputRefusals(): ReadonlyMap<string, Error>;
}

/** The eligibility gate a source was cleared by. */
export type EligibilityTier = "database";

/**
 * Everything one instructed build run reads and records, in one place: the
 * run's fixed inputs, and the per-source outcomes the loop accumulates and the
 * run reports when it ends.
 */
export interface InstructedRun
   extends Pick<
      InstructedBuildOptions,
      | "compiled"
      | "environment"
      | "owner"
      | "buildMetadata"
      | "incremental"
      | "clearedTiers"
      | "packageRuns"
      | "uniqueness"
      | "freshness"
      | "onBuildStarted"
      | "rebuiltToVerify"
      | "targets"
      | "committedBuild"
      | "resumed"
      | "recordResumeMove"
      | "buildRefusal"
      | "buildRefusalNow"
   > {
   planFacts: ChainedPlanFacts;
   index: InstructionIndex;
   manifest: Manifest;
   entries: Record<string, ManifestEntry>;
   failures: Record<string, SourceFailure>;
   /**
    * The instructions a planned source resolved to in the loop: every other
    * instruction is failed when the loop ends (recordUnresolvedInstructions),
    * so each instructed source ends in `entries` or `failures`.
    */
   resolvedInstructions: Set<BuildInstruction>;
   // The sources that failed (or were refused) so far, by sourceID, so a
   // dependent refused for want of one inherits its classification.
   failedBySourceID: Map<string, FailedUpstream>;
   /** The refusal of an input that stopped a table's build, its own or of a table it reads, by content address. */
   inputRefusals: Map<string, Error>;
   // sourceID -> the sourceIDs on the tables it reads, across every build.
   upstreamsBySourceID: Map<string, string[]>;
   failedReasons: string[];
   refusals: MaterializationEligibilityError[];
   /**
    * Refusals not yet recorded against their address.
    * A refused source can share its content address with an eligible sibling
    * (a base and its `extend`); the refusal is decided after the loop, so it
    * fails the address only when no sibling built it, whatever the order.
    */
   pendingRefusals: PendingRefusal[];
   /**
    * Sources auto-run already refused (deriveSelfInstructions), by sourceID.
    * One sharing an eligible sibling's address still reaches the loop through
    * that sibling's instruction; it is skipped, already reported.
    */
   priorRefusedIDs: ReadonlySet<string>;
   /**
    * The planned sources on each content address, computed on first use (see
    * databaseRefusalOn). A source whose address cannot be computed is absent.
    */
   sourceIDsByAddress?: Map<string, string[]>;
   /**
    * Per content address, the sources on it the database gate refuses, in
    * sourceID order; decided on first use (see databaseRefusalOn).
    */
   databaseRefusalsByAddress?: Map<string, DatabaseRefusal[]>;
   /**
    * Set when a source its own gate admits was not built because a database
    * sibling on its table is refused; such a run is not failed as one whose
    * every source was refused.
    */
   heldBackBySibling?: boolean;
   /** Content addresses a source of this run built (not carried, not failed). */
   builtAddresses: Set<string>;
   /**
    * Addresses answered "already built" from an entry read back from the
    * table's stamp, which carries no key checks of its build.
    */
   readBackAddresses?: Set<string>;
   builtSources: string[];
   // Keyed by physical table, not content address: the address says what a
   // table CONTAINS, the coordinate says which table it IS, and only the latter
   // answers "have I written this already".
   writtenTargets: Map<string, { sourceEntityId: string; sourceName: string }>;
   /**
    * Tables whose build failed this run, by the same key, with the error: a
    * second route to one takes that failure instead of building it again.
    */
   failedTargets?: Map<string, { sourceEntityId: string; err: unknown }>;
   /** The run's cancellation: a source failing after it is `cancelled`. */
   signal?: AbortSignal;
   /**
    * Tables built from a stored table the plan's edges do not name (a rollup
    * over its base's table), by address: what each read, for its freshness
    * anchor (freshness_stamp.ts).
    */
   readFrom?: Map<string, string[]>;
}

/** One source the database gate refuses, as databaseRefusalOn reports it. */
export interface DatabaseRefusal {
   sourceID: string;
   name: string;
   reason: EligibilityRefusalReason | undefined;
   message: string;
}

/** One gate refusal, held until the run knows whether its address was built. */
export interface PendingRefusal {
   /** The address the refusal would fail. */
   failedKey: string;
   failure: SourceFailure;
   /** The same refusal, per source, for the run's `refusedSources` metadata. */
   refused: RefusedSource;
   /**
    * The refused source's sourceID, so an address's recorded failure is
    * chosen in a stable order.
    */
   sourceID: string;
   /**
    * True when the source's own gate refused it; false when it is refused only
    * because a sibling on its database address is. An address's recorded
    * failure prefers an own refusal, so it names the gated source whatever the
    * run order.
    */
   own: boolean;
}

/** A run's instructions, indexed both ways a source can find its own. */
interface InstructionIndex {
   bySourceID: Map<string, BuildInstruction>;
   bySourceEntityId: Map<string, BuildInstruction>;
   /** The run's planned sources, when known, so a sourceID is judged by it. */
   planned?: Readonly<Record<string, unknown>>;
}

/** The instruction one source builds under, and how it was found. */
export interface ResolvedInstruction {
   instruction: BuildInstruction;
   /** Matched by `sourceID`, i.e. a caller-supplied (orchestrated) instruction. */
   orchestrated: boolean;
   /** The content address, when matching had to compute it. */
   sourceEntityId?: string;
}

export function indexInstructions(
   instructions: BuildInstruction[],
   planned?: Readonly<Record<string, unknown>>,
): InstructionIndex {
   // Indexed by sourceID first, so a source is found whatever address the
   // run compiles it to; its sourceEntityId is the address the served plan
   // gave it (validateInstructions), which a sourceID-matched build reports
   // under or refuses (`definition_changed`), never moves. The
   // sourceEntityId index is the fallback for instructions without a
   // sourceID (e.g. standalone auto-run).
   const bySourceID = new Map<string, BuildInstruction>();
   const bySourceEntityId = new Map<string, BuildInstruction>();
   for (const instruction of instructions) {
      if (instruction.sourceID) {
         bySourceID.set(instruction.sourceID, instruction);
      }
      // One address, several instructions naming DIFFERENT tables: a host that
      // mints a physical name per source produces this whenever sources share
      // one artifact (`#@ persist` is inherited; `extend` does not change the
      // materialization SQL). With `sourceID`s every named table is built and
      // all but the last go unreferenced; without them the last instruction
      // wins and the others are never built.
      //
      // Reported, not resolved: picking one would leave the host holding an
      // anchor for a table the build declined to write, which is worse and
      // invisible from its side. The fix belongs where the names are minted.
      const clash = bySourceEntityId.get(instruction.sourceEntityId);
      if (clash && clash.physicalTableName !== instruction.physicalTableName) {
         recordSharedAddressInstructions();
         logger.warn(
            "One content address was instructed to build more than one table",
            {
               sourceEntityId: instruction.sourceEntityId,
               physicalTableNames: [
                  clash.physicalTableName,
                  instruction.physicalTableName,
               ],
            },
         );
      }
      bySourceEntityId.set(instruction.sourceEntityId, instruction);
   }
   return { bySourceID, bySourceEntityId, ...(planned ? { planned } : {}) };
}

/** What a run addresses a planned table from ({@link plannedAddressOf}). */
type AddressedPlan = Pick<
   RunPlan,
   | "tables"
   | "connectionDigests"
   | "tableFolds"
   | "upstreamSchemas"
   | "addresses"
>;

/**
 * The instruction that applies to one persist source, or undefined when the
 * run has nothing to build for it.
 */
export function resolveInstruction(
   index: InstructionIndex,
   persistSource: PersistSource,
   plan: AddressedPlan,
): ResolvedInstruction | undefined {
   // sourceID first, so the source is found whatever address the run
   // compiles it to; the sourceEntityId lookup is the fallback for
   // instructions without one.
   const orchestratedInstruction = index.bySourceID.get(persistSource.sourceID);
   if (orchestratedInstruction) {
      return { instruction: orchestratedInstruction, orchestrated: true };
   }

   // Resolved BEFORE any eligibility assert runs: an uninstructed source (a
   // refused sibling the caller never asked to build) must be skipped, not
   // examined, or its 422 aborts the whole run.
   //
   // A free-parameter or given source has no address, and the wire build
   // plan omits it, so no caller can hold an id for it. Treat the throw as
   // "no match" rather than abort every other instructed source.
   let sourceEntityId: string;
   try {
      sourceEntityId = plannedAddressOf(
         plan,
         persistSource.sourceID,
         persistSource,
      );
   } catch {
      return undefined;
   }
   const instruction = index.bySourceEntityId.get(sourceEntityId);
   if (!instruction) return undefined;
   // The address is the fallback for an instruction WITHOUT a sourceID. One
   // that names another planned source was the host's for that source alone:
   // this one (an extension sharing its address) was not instructed, so it is
   // skipped. Its table is the named source's, which it reads by address
   // through its own gate; serving judges it from the plan, not this run.
   if (
      instruction.sourceID !== undefined &&
      instruction.sourceID !== persistSource.sourceID &&
      index.planned?.[instruction.sourceID] !== undefined
   ) {
      return undefined;
   }
   return { instruction, orchestrated: false, sourceEntityId };
}

/**
 * The plan's refusal of the source an instruction names: by its `sourceID`
 * when it carries one, else by its content address through the plan the
 * caller read (`served`), where a base and its `extend` share one address,
 * so every source on it is consulted, in sourceID order.
 */
export function planRefusalOf(
   served: Readonly<Record<string, { sourceEntityId: string }>>,
   refusals: Readonly<Record<string, RefusedSource>>,
): (instruction: BuildInstruction) => RefusedSource | undefined {
   const sourceIDsByAddress = new Map<string, string[]>();
   for (const [sourceID, source] of Object.entries(served)) {
      const ids = sourceIDsByAddress.get(source.sourceEntityId) ?? [];
      ids.push(sourceID);
      sourceIDsByAddress.set(source.sourceEntityId, ids);
   }
   return (instruction) => {
      if (instruction.sourceID !== undefined) {
         return refusals[instruction.sourceID];
      }
      const ids = sourceIDsByAddress.get(instruction.sourceEntityId) ?? [];
      for (const sourceID of [...ids].sort()) {
         if (refusals[sourceID]) return refusals[sourceID];
      }
      return undefined;
   };
}

/**
 * Two definitions on one physical table is refused BEFORE anything is
 * written. A mid-loop throw would leave the pair's FIRST table already
 * replaced, and nothing restores the rows it overwrote.
 *
 * Not host-only: a host's instructions can put two definitions on one table
 * that the model does not, so this build refuses them itself.
 */
export function assertNoTableCollisions(
   builds: RunPlan["builds"],
   plan: AddressedPlan,
   index: InstructionIndex,
): void {
   // Keyed by the table segment on its connection: `main.t`
   // and `t` may be one table, as the plan's collision check reads them
   // (tableNamesMeet).
   const claimedBy = new Map<
      string,
      {
         sourceName: string;
         sourceEntityId: string;
         table: string;
         sql?: string;
      }[]
   >();
   const collisions: {
      first: string;
      second: string;
      table: string;
      /** Same query, different stored columns (foldDistinctTableNames). */
      sameQuery: boolean;
   }[] = [];
   const sqlOf = (source: PersistSource) => {
      try {
         return addressSQL(source);
      } catch {
         return undefined;
      }
   };
   for (const build of builds) {
      for (const { sourceID, source: persistSource } of sourcesInBuildOrder(
         build,
         plan.tables,
      )) {
         let address: string;
         try {
            address = plannedAddressOf(plan, sourceID, persistSource);
         } catch {
            // getSQL() throws for a source the eligibility gate is about to
            // refuse with a clean 422. That refusal is the build loop's to
            // give; a source with no readable address claims no table here.
            continue;
         }
         const instruction =
            index.bySourceID.get(persistSource.sourceID) ??
            index.bySourceEntityId.get(address);
         if (!instruction) continue;
         // Compared as the plan compares them: folded where the dialect
         // folds table names to one case.
         const table = tableNamesFoldCase(persistSource.dialectName)
            ? instruction.physicalTableName.toLowerCase()
            : instruction.physicalTableName;
         const target = JSON.stringify([
            build.connectionName,
            tableNameParts(table).leaf,
         ]);
         const claims = claimedBy.get(target) ?? [];
         const sql = sqlOf(persistSource);
         const other = claims.find(
            (c) =>
               c.sourceEntityId !== address && tableNamesMeet(c.table, table),
         );
         if (other) {
            collisions.push({
               first: other.sourceName,
               second: persistSource.name,
               table: instruction.physicalTableName,
               sameQuery: sql !== undefined && sql === other.sql,
            });
         }
         claims.push({
            sourceName: persistSource.name,
            sourceEntityId: address,
            table,
            sql,
         });
         claimedBy.set(target, claims);
      }
   }
   for (const c of collisions) {
      recordTableCollision();
      logger.warn("Two definitions are materializing into one table", {
         physicalTableName: c.table,
         sourceNames: [c.first, c.second],
      });
   }
   if (collisions.length > 0) {
      const detail = collisions
         .map(
            (c) =>
               `'${c.first}' and '${c.second}' ` +
               (c.sameQuery
                  ? `compile to the same query but store different columns, ` +
                    `yet both materialize`
                  : `compile to different SQL but both materialize`) +
               ` into table '${c.table}'`,
         )
         .join("; ");
      throw new MaterializationEligibilityError({
         message:
            `${detail}, so each would overwrite the other's rows while both ` +
            `resolve to it at serve time. Give them distinct definitions, or ` +
            `distinct physical names: a model-declared collision is fixed ` +
            `with '#(materialize) name=', a host-assigned one by the caller that ` +
            `minted the names.`,
      });
   }
}

/** Record one instructed source's build failure on the run. */
export function recordInstructedBuildFailure(
   run: InstructedRun,
   persistSource: PersistSource,
   instruction: BuildInstruction,
   sourceEntityId: string,
   buildErr: unknown,
   /** What the source's build would make and how, for its build event. */
   build: {
      kind: BuildKind;
      tier: BuildTier;
      method: BuildMethod;
      durationMs?: number;
   },
): void {
   // One source failing does not end the build; the reason is recorded per
   // source so a consumer can attribute it. A build that loses every source
   // still fails.
   //
   // A warehouse error can echo credentials and this value is persisted, so
   // it is redacted against the connection CONFIG (where declared secrets
   // live), not the live connection: an accessor on a torn-down connection can
   // throw mid-walk and fail the run, and secrets held in a Map are never
   // walked. A connection missing from the environment makes
   // getApiConnection throw; fall back to the connection-free redactor rather
   // than leak.
   // A managed connection's build writes with a storage destination's
   // credentials (managed_build.ts), so those are redacted too.
   // A DuckDB INTERNAL or FATAL error is recorded as fixed words, as a load
   // records it: the build session keeps its instance alive past one, so the
   // hard close never rewrites it, and its text can quote a value or a path.
   const refusedInput = refusedInputFields(buildErr, persistSource.name);
   let reason =
      withheldFatalMessage(buildErr) ??
      redactedReason(refusedInput?.reason ?? errMessage(buildErr));
   function redactedReason(text: string): string {
      try {
         return redactConnectionSecrets(
            text,
            ...managedWriteConfigs(
               run.environment.getApiConnection(persistSource.connectionName),
               run.environment.listStorageDestinations?.() ?? [],
            ),
         );
      } catch {
         return redactSecrets(text);
      }
   }
   // Classified against the upstreams that already failed in this run: a
   // dependent refused because its upstream failed fails for the upstream's
   // reason, which it names, and inherits the upstream's classification.
   const failedUpstreams = failedUpstreamsOf(
      persistSource.sourceID,
      buildErr,
      run.upstreamsBySourceID,
      run.failedBySourceID,
   );
   const { retryable, upstreamDetail } = classifySourceFailure(
      buildErr,
      failedUpstreams,
   );
   // Malloy's strict manifest miss is the compiler's wording (a source id, a
   // build id): said instead as the upstream by name and file, and why it has
   // no table, with what Malloy adds after it read from the redacted
   // message. The upstreams' reasons were redacted when recorded.
   const missReason = strictMissReason(
      persistSource.name,
      buildErr,
      failedUpstreams,
      { message: reason, packagePath: run.environment.getPackagePath?.() },
   );
   if (missReason !== undefined) reason = missReason;
   else if (upstreamDetail) reason = `${reason}; ${upstreamDetail}`;
   // A dependent of sources that an input stopped is stopped by it too.
   const inputRefusal =
      refusedInput !== undefined
         ? (buildErr as Error)
         : upstreamDetail !== undefined &&
             failedUpstreams.every((u) => u.inputRefusal)
           ? failedUpstreams[0]?.inputRefusal
           : undefined;
   if (inputRefusal) run.inputRefusals.set(sourceEntityId, inputRefusal);
   run.failedBySourceID.set(persistSource.sourceID, {
      name: persistSource.name,
      reason,
      retryable,
      ...(inputRefusal ? { inputRefusal } : {}),
   });
   // A build that lost a source does not throw, so without this event the
   // failure is invisible in the server's own output. The reason stays on the
   // run's record: a driver's message can quote SQL, so the log has its code.
   // Once per address, as the record counts it: a base and its `extend` share
   // one table, and the loop tries it again for the second.
   if (!run.failures[sourceEntityId]) {
      reportSourceFailed(
         {
            ...build,
            sourceEntityId,
            sourceName: persistSource.name,
            physicalTableName: instruction.physicalTableName,
         },
         buildErr,
         retryable,
         run.signal?.aborted ?? false,
      );
   }
   run.failedReasons.push(`${persistSource.name}: ${reason}`);
   run.failures[sourceEntityId] = {
      sourceEntityId,
      sourceName: persistSource.name,
      materializedTableId: instruction.materializedTableId,
      physicalTableName: instruction.physicalTableName,
      reason,
      // Omitted when the error is not recognized, so the consumer keeps its
      // own judgment, as for a Publisher that predates the field; and for a
      // source the run's cancel stopped, which did not fail (the run settles
      // CANCELLED, and its status is the signal).
      ...(retryable !== undefined && !run.signal?.aborted ? { retryable } : {}),
      // Keyed like a successful ManifestEntry.
      connectionName: persistSource.connectionName,
      // A bounded code beside the prose, for a refusal a client branches on.
      ...(buildErr instanceof TableOwnershipError ||
      buildErr instanceof DefinitionChangedError ||
      buildErr instanceof ContractCaptureFailedError ||
      buildErr instanceof SchemaIncompatibleError ||
      buildErr instanceof UpstreamConnectionUnprovenError ||
      buildErr instanceof MergeKeyNullError ||
      buildErr instanceof CutSwapUnsettledError ||
      buildErr instanceof FenceStaleError
         ? { code: buildErr.code }
         : inputRefusal
           ? { code: "source_refused" as const }
           : {}),
      // The session broker refused one of its statements: when to try again,
      // and why, as the 503 says it.
      ...(run.signal?.aborted ? {} : (brokerRefusalFields(buildErr) ?? {})),
   };
   // A failed source has no entry: a seeded one names the PRIOR
   // generation's table, which a serve binding would serve as fresh.
   delete run.entries[sourceEntityId];
}

/**
 * The record a run keeps for a source the eligibility gate refused, in the
 * plan's `RefusedSource` shape so both report it identically.
 */
export function refusalRecord(
   persistSource: PersistSource,
   err: MaterializationEligibilityError,
   tier: RefusedSource["tier"],
   modelPath: string | undefined,
   /** Its planned table's kind, which names its mechanism (`origin`). */
   kind?: Parameters<typeof originOfTable>[0],
): RefusedSource {
   return {
      origin: originOfTable(
         kind ??
            (isPersistedResultSourceID(persistSource.sourceID)
               ? "view"
               : "persist"),
         persistSource.sourceID,
      ),
      name: persistSource.name,
      sourceID: persistSource.sourceID,
      ...(modelPath ? { modelPath } : {}),
      tier,
      reason: err.reason || "authorize",
      message: errMessage(err),
   };
}

/**
 * The run-level refusal when every targeted source was refused. Several
 * refusals are joined so the run names every source, not only the first.
 */
export function allSourcesRefusedError(
   errors: MaterializationEligibilityError[],
): MaterializationEligibilityError {
   if (errors.length === 1) return errors[0];
   const reason = errors.every((e) => e.reason === errors[0].reason)
      ? errors[0].reason
      : undefined;
   return new MaterializationEligibilityError({
      message: errors.map((e) => e.message).join("; "),
      reason,
   });
}
