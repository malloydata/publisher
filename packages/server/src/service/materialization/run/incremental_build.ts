// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The run-level half of incremental materialization: per source, decide whether
 * this refresh is a bounded DELTA or a full SEED, and record the boundary reached.
 *
 * The mechanics (probes, range arithmetic, DML text) live in incremental_apply.ts,
 * which knows nothing about a run. This module reads each source's recorded
 * boundary (a host's echoed ledger, else the bound manifest entry's), calls
 * the planner and issues the DML; the boundary reached travels back only on
 * the manifest entry the run reports ({@link ledgerFields}). There is no
 * per-process ledger store: a boundary is in force once the manifest that
 * names it commits, so it can only lag its table, never skip a row.
 *
 * Surface: the run's context ({@link incrementalRunContext}), a source's
 * refresh and lineage ({@link sourceIncrementalRefresh},
 * {@link incrementalLineage}), the plan and its step
 * ({@link planSourceRefresh}, {@link applyIncrementalStep},
 * {@link refreshOneSourceIncrementally}), and the boundary a full rebuild
 * reached ({@link boundaryAfterSeed}). Read by the database tier, the
 * instructed build and the service.
 *
 * Effects: the delta's SQL in the warehouse; logs and counts each step.
 */

import { transactsInScriptingBlock } from "./warehouse_sql";
import { fenceStaleOf, withFenceFirst } from "./fence_in_place";
import { STORED_ADDRESS_SCHEME } from "../../address/stored_address";
import { stampAddress } from "./table_mark_sql";
import type { BoundBuild } from "../domain/types";
import type { UpstreamTypes } from "../domain/upstream_schemas";
import { entryGeneration, isGeneration } from "../domain/generation";
import { captureDatabaseContract } from "./column_contract_capture";
import { builtTableSchema } from "./database_schema_capture";
import type { TableSchemaReader } from "../../inputs/schema_reader";
import type { Connection as ReadConnectionSource } from "@malloydata/malloy";
import { recordedTableKey } from "../domain/physical_table";
import { logger } from "../../../logger";
import { persistSourceDeclaredColumns } from "../stored_column_types";
import type { PersistSource } from "@malloydata/malloy";
import { Manifest } from "@malloydata/malloy";
import { recordIncrementalStep } from "./run_telemetry";
import type {
   BuildInstruction,
   IncrementalStrategy,
   LateRows,
   LedgerEntry,
   MalformedLedgerEntry,
   ManifestEntry,
   MergeKeyNotUnique,
} from "../domain/types";
import {
   collectIncrementalDeclarations,
   deriveColumns,
   type RunPlan,
} from "./run_plan";
import { capabilitiesOf } from "../domain/dialect";
import {
   isRenderableWatermarkType,
   markRule,
   readMarkRule,
   type MarkRule,
} from "../domain/watermark";
import { errMessage } from "../../../utils";
import { enterSessionScope } from "../../sessions/scope";
import {
   applyDeltaScript,
   countLateRows,
   deltaHoldsNullKey,
   isMergeKeyGuardFailure,
   isMergeKeyNullFailure,
   MergeKeyNullError,
   mergeGuardedInStatement,
   planIncrementalStep,
   probeRepeatedKey,
   probeRepeatedKeyInRange,
   probeServerVersion,
   lineageMatchColumns,
   seedCoveredThrough,
   throwIfCancelled,
   type DeltaTarget,
   type ExtensionParent,
   type IncrementalLineage,
   type IncrementalStep,
   type RecordedBoundary,
   type SqlRunner,
   type WatermarkBound,
} from "./incremental_apply";
import { capturedNativeSchema } from "./database_native_types";
import {
   coordinateWithParent,
   ledgerParentOf,
   type ParentStep,
} from "./incremental_upstream";
import type { LedgerParent, UnprovenGeneration } from "../domain/incremental";
import type { WriteRecord } from "../domain/serving_line";
import {
   INCREMENTAL_LATE_ROWS_CODE,
   INCREMENTAL_MERGE_KEY_NOT_UNIQUE_CODE,
   type IncrementalCheckFinding,
   LEDGER_ADVANCES_CAP,
   type LedgerAdvanceChain,
   MATERIALIZE_EXTENSION_GENERATION_UNPROVEN_CODE,
   type IncrementalDeclaration,
   ledgerGeneration,
   readAdvanceChain,
} from "../domain/incremental";

/**
 * One build's incremental context, assembled once per run; every field is
 * constant for the run.
 *
 * `now` is captured ONCE: it caps every date or timestamp mark, and every
 * rolling window's delete is measured from it, so a downstream source never
 * records coverage its upstream does not have.
 */
export interface IncrementalRunContext {
   environmentId: string;
   packageName: string;
   materializationId: string;
   /**
    * The run's `reseed`: every incremental source rebuilds in full. Not the
    * run's `forceRefresh`, which every scheduled fire sets and which only
    * defeats skip-if-unchanged: an incremental source still takes a delta.
    */
   reseed: boolean;
   now: Date;
   /** sourceID -> the source's resolved declaration. */
   declarations: Record<string, IncrementalDeclaration>;
   /**
    * The caller-supplied ledger (`buildInstructions.ledger`), indexed by table
    * (see {@link indexCallerLedger}). When present (even empty) it is the
    * complete ledger for the whole run: {@link boundLedger} is not read, so a
    * table it omits has no boundary and seeds (`no_boundary`), even when the
    * bound manifest holds one. Omitting an entry is how a host forces a
    * reseed. The manifest entry's `ledger` is how the advance travels back.
    *
    * Run-level because a boundary read from one authority and written to another
    * is one neither can be held to.
    */
   callerLedger?: ReadonlyMap<string, RecordedBoundary>;
   /**
    * The boundaries read when no {@link callerLedger} was supplied, indexed by
    * table the same way: each from the `ledger` on a manifest entry the
    * package's runs committed. A standalone run reads each incremental
    * source's newest entry through supersession (domain/serving_line.ts,
    * `newestIncrementalEntries`), so a table another version rebuilt, or a
    * later run recorded again, yields none and the source seeds; a host's run
    * that echoes no ledger reads what the host bound. A boundary is in force
    * only once the manifest naming it commits, so it lags its table after a
    * run that failed part-way, and the next delta re-reads more. Absent:
    * none recorded.
    */
   boundLedger?: ReadonlyMap<string, RecordedBoundary>;
   /**
    * Records, on the run's own record, that it is about to swap a full
    * rebuild of `record`'s table into place, at the generation it writes
    * (WRITES_KEY, `rebuilt`, domain/serving_line.ts). Awaited before the swap, and a rebuild whose
    * record fails is not swapped in: a run that swapped and then stopped
    * before its manifest committed would otherwise leave the older boundary
    * in force over rows it does not describe. Absent: nothing recorded.
    */
   noteReseed?: (record: Omit<WriteRecord, "rebuilt">) => Promise<void>;
   /**
    * Each entry dropped from {@link callerLedger} at create, by the
    * `physicalTableName` it named: what was wrong with it, and, for a stale
    * one, its reason. Its source seeds as any source with no entry does,
    * under `ledger_entry_malformed` (or the stale entry's `lineage_changed`)
    * rather than `no_boundary`, so a dropped entry is told apart from a
    * missing one.
    */
   malformedCallerLedger?: ReadonlyMap<
      string,
      {
         defect: string;
         reasonCode?:
            | "lineage_changed"
            | "address_scheme_changed"
            | "table_renamed";
      }
   >;
   /**
    * The `lateRows` the package's bound manifest reports, by content address:
    * what earlier deltas' late-row checks found and no rebuild has cleared.
    * A delta or a skip carries it onto its entry, so the warning stays until
    * the source is rebuilt in full. Read from the BOUND manifest, so a run a
    * host instructs carries what the host bound, with no field of its own.
    */
   priorLateRows?: ReadonlyMap<string, LateRows>;
   /**
    * Told what a refresh found of a source's checks, by content address: a
    * `merge_key=` repeated in the source (its delta rolled back, or its
    * rebuilt table repeating a key), a check that failed (the source is
    * rebuilt in full every refresh until it runs), or a check passed. The
    * package warns of the first two until the check passes.
    */
   noteIncrementalCheck?: (
      sourceEntityId: string,
      finding: IncrementalCheckFinding,
   ) => void;
   /**
    * The sources whose newest merge-key check in this run found a key
    * repeated, by content address: reported on each one's manifest entry
    * ({@link mergeKeyNotUniqueFields}).
    */
   repeatedMergeKeys?: Set<string>;
   /**
    * The sources whose merge key this run checked, whatever it found, by
    * content address: an entry of any other carries
    * {@link priorMergeKeysNotUnique} forward.
    */
   checkedMergeKeys?: Set<string>;
   /**
    * The `mergeKeyNotUnique` the package's bound manifest reports, by
    * content address, each with the run that advanced the build it is of
    * (that entry's `ledger.advancedBy`), both read from one bound snapshot.
    * A refresh that does not check the key again carries it onto its entry,
    * so the warning, built from the bound manifest on every replica, stays
    * until a check passes; only for a source in {@link boundIsPriorBuild}.
    * Defensive: a repeat records no boundary, so no refresh starts from its
    * build today.
    */
   priorMergeKeysNotUnique?: ReadonlyMap<
      string,
      { finding: MergeKeyNotUnique; advancedBy?: string }
   >;
   /**
    * The sources whose refresh starts from the build their
    * {@link priorMergeKeysNotUnique} finding is of (that build's
    * `advancedBy` is the recorded boundary's), by content address, filled as
    * each is planned. A caller's ledger, or a newer store entry, can name
    * another build, whose check may have passed, so a finding is carried
    * only for these.
    */
   boundIsPriorBuild?: Set<string>;
   /**
    * Each incremental source's step in this run, by content address, filled
    * as it is planned: what an extension over it reads to follow it
    * ({@link coordinateWithParent}).
    */
   parentSteps?: Map<string, ParentStep>;
   /**
    * For a standalone run: which build of each parent's table each bound
    * entry was reached over, by the entry's address, from the manifest bound
    * when the run started ({@link boundParentReads}). Not read when the
    * caller supplies the ledger: a worker's bound manifest may lag the
    * host's, and the ledger entry carries it.
    */
   boundParentReads?: ReadonlyMap<string, readonly LedgerParent[]>;
   /**
    * The extensions this run rebuilt because no record said which build of
    * their parent's table they last read; the package warns about them.
    */
   unprovenGenerations?: UnprovenGeneration[];
   /**
    * For each source whose refresh applied nothing: the run that last
    * changed its table, from its recorded boundary, by content address.
    */
   skippedAdvancedBy?: Map<string, string>;
   /**
    * The package's bound manifest entries' `builtAt`, `ledger`, `generation`
    * and `builtAddress`, by content address, as bound when the run started:
    * the build an incremental source's step starts from, as its entry names
    * it. Each is read only while the entry's `ledger.advancedBy` is the
    * recorded boundary's, so a bound manifest that lags the boundary in
    * force proves nothing.
    */
   boundEntries?: ReadonlyMap<string, BoundBuild>;
   /**
    * For a host's run: its `referenceManifest` entries' `builtAt`, `ledger`,
    * `generation` and `builtAddress`, by content address, as the host sent
    * them. Read before {@link boundEntries}, as a reference is read before
    * the bound manifest: the build an incremental source's step starts
    * from, while the entry's `ledger.advancedBy` is the recorded
    * boundary's.
    */
   referenceEntries?: ReadonlyMap<string, BoundBuild>;
   /**
    * For each source whose refresh applied nothing: the generation of the
    * build that last wrote its table, by content address, when its bound
    * entry is that build at this address. A refresh that applied nothing
    * keeps it.
    */
   skippedGeneration?: Map<string, number>;
   /**
    * The upstream column types each planned table's build reads
    * (live_upstream_types.ts), by its sourceID: `live`, read from the
    * database now, or a throw; `ofEntry`, as a bound entry's
    * `upstreamSchemas` records them. Absent (a host object that reads
    * none): no refresh compares or records them.
    */
   upstreamTypes?: {
      live(sourceID: string): Promise<UpstreamTypes>;
      ofEntry(
         sourceID: string,
         schemas: BoundBuild["upstreamSchemas"],
      ): UpstreamTypes | undefined;
   };
   /**
    * The live types this run read for each incremental source's refresh, by
    * content address: read once, before anything the refresh writes, compared
    * with its table's record, and recorded on its ledger entry.
    */
   upstreamTypesRead?: Map<string, UpstreamTypes>;
}

/**
 * The ledger key holding the upstream column types the table's last full
 * build read (`LedgerEntry.upstreamTypes`).
 */
const LEDGER_UPSTREAM_TYPES_KEY = "upstreamTypes";

/**
 * The upstream types `sourceID`'s build reads, live: read once in a run,
 * just before the refresh that compares or records them. Undefined when the
 * run reads none.
 */
export async function liveTypesFor(
   context: IncrementalRunContext,
   lineage: IncrementalLineage,
   sourceID: string,
): Promise<UpstreamTypes | undefined> {
   const read = context.upstreamTypesRead?.get(lineage.sourceEntityId);
   if (read || !context.upstreamTypes) return read;
   const live = await context.upstreamTypes.live(sourceID);
   (context.upstreamTypesRead ??= new Map()).set(lineage.sourceEntityId, live);
   return live;
}

/**
 * Why a refresh that would add to its table, or leave it, must rebuild it in
 * full: an upstream column's type differs from the one the table's last full
 * build read, or nothing records what that build read. The record is the
 * ledger entry's own; else, for a table built before the entry had one, the
 * `upstreamSchemas` of the bound entry, when that entry is the build the
 * boundary names. Undefined when the types are the same.
 */
async function typesAgainstRecord(
   context: IncrementalRunContext,
   lineage: IncrementalLineage,
   recorded: RecordedBoundary | null,
   sourceID: string,
): Promise<Extract<IncrementalStep, { mode: "seed" }> | undefined> {
   const live = await liveTypesFor(context, lineage, sourceID);
   if (!live) return undefined;
   const own = recorded?.extensions?.[LEDGER_UPSTREAM_TYPES_KEY];
   const record = Array.isArray(own)
      ? own
      : context.upstreamTypes?.ofEntry(
           sourceID,
           boundBuildsOf(context, lineage, recordedAdvancedBy(recorded)).find(
              (entry) => entry.upstreamSchemas !== undefined,
           )?.upstreamSchemas,
        );
   if (!record) {
      return {
         mode: "seed",
         reasonCode: "upstream_types_unrecorded",
         reason:
            "nothing records the upstream column types the table's last full build read",
      };
   }
   return JSON.stringify(record) === JSON.stringify(live)
      ? undefined
      : {
           mode: "seed",
           reasonCode: "upstream_types_changed",
           reason:
              "an upstream column's type is not the one the table's last full build read",
        };
}

/** The `LedgerEntry` keys this release reads; any other key is an extension. */
const KNOWN_LEDGER_KEYS: ReadonlySet<string> = new Set([
   "connectionName",
   "physicalTableName",
   "coveredThrough",
   "coveredThroughType",
   "markRule",
   "watermark",
   "mergeKeys",
   "strategy",
   "sourceEntityId",
   "addressScheme",
]);

/** The keys of a wire ledger entry this release does not know, or undefined. */
function ledgerExtensions(
   entry: LedgerEntry,
): Record<string, unknown> | undefined {
   const extra = Object.entries(entry).filter(
      ([key]) => !KNOWN_LEDGER_KEYS.has(key),
   );
   return extra.length > 0 ? Object.fromEntries(extra) : undefined;
}

/**
 * Index the `ledger` each manifest entry records by table, as
 * {@link indexCallerLedger} indexes a caller's: the run's
 * {@link IncrementalRunContext.boundLedger}. An entry with no `ledger` (no
 * boundary, or one from before 0.17) adds nothing, so its source seeds once.
 */
export function indexBoundLedger(
   entries: Iterable<Pick<ManifestEntry, "ledger">>,
): Map<string, RecordedBoundary> {
   const ledgers: LedgerEntry[] = [];
   for (const entry of entries) if (entry.ledger) ledgers.push(entry.ledger);
   return indexCallerLedger(ledgers);
}

/**
 * Index a caller-supplied ledger by table ({@link recordedTableKey}),
 * converting each wire entry into the boundary shape the planner reads. Every
 * field is one the publisher reported on a manifest entry, echoed back; keys
 * this release does not know ride along as `extensions`, untouched.
 */
export function indexCallerLedger(
   entries: LedgerEntry[],
): Map<string, RecordedBoundary> {
   const index = new Map<string, RecordedBoundary>();
   for (const entry of entries) {
      const extensions = ledgerExtensions(entry);
      const rule = readMarkRule(entry.markRule);
      index.set(
         recordedTableKey({
            connectionName: entry.connectionName,
            physicalTableName: entry.physicalTableName,
         }),
         {
            sourceEntityId: entry.sourceEntityId,
            coveredThroughValue: entry.coveredThrough,
            coveredThroughType: entry.coveredThroughType,
            ...(rule ? { markRule: rule } : {}),
            watermarkDimension: entry.watermark,
            mergeKeyDimensions: entry.mergeKeys ?? [],
            derivedStrategy: entry.strategy,
            physicalTableName: entry.physicalTableName,
            connectionName: entry.connectionName,
            ...(typeof entry.addressScheme === "string"
               ? { addressScheme: entry.addressScheme }
               : {}),
            ...(extensions ? { extensions } : {}),
         },
      );
   }
   return index;
}

/**
 * A source's incremental refresh in this run: the run's context with the
 * lineage the source's declaration implies, or undefined when the run declared
 * none, the source has no content address, or it is not a delta candidate
 * ({@link incrementalLineage}). The table is written in the source's own
 * dialect. The build dispatch and
 * the skip-if-unchanged check share this one predicate so they never disagree.
 */
export function sourceIncrementalRefresh(
   context: IncrementalRunContext | undefined,
   persistSource: Pick<
      PersistSource,
      "sourceID" | "dialectName" | "connectionName"
   >,
   table: {
      physicalTableName: string;
      sourceEntityId: string | undefined;
      /** For an incremental extension table: the parent it follows. */
      parent?: ExtensionParent;
   },
): { context: IncrementalRunContext; lineage: IncrementalLineage } | undefined {
   if (!context || !table.sourceEntityId) return undefined;
   const lineage = incrementalLineage({
      declaration: context.declarations[persistSource.sourceID],
      dialect: persistSource.dialectName,
      physicalTableName: table.physicalTableName,
      connectionName: persistSource.connectionName,
      sourceEntityId: table.sourceEntityId,
   });
   if (!lineage) return undefined;
   return {
      context,
      lineage: table.parent ? { ...lineage, parent: table.parent } : lineage,
   };
}

/**
 * The lineage a source's declaration implies, or undefined when this source is
 * not a candidate for a delta: build it the ordinary way and leave the ledger
 * alone. A declared-incremental source failing these checks is REJECTED at
 * publish and at every load (see incremental_policy.ts); one that reaches a
 * build anyway builds full.
 */
export function incrementalLineage(params: {
   declaration: IncrementalDeclaration | undefined;
   /**
    * The source's dialect, which has to be able to express a bounded range,
    * and the one the DML is issued in.
    */
   dialect: string;
   physicalTableName: string;
   connectionName: string;
   /** The source's content address — see IncrementalLineage.sourceEntityId. */
   sourceEntityId: string;
}): IncrementalLineage | undefined {
   const d = params.declaration;
   if (!d?.incremental) return undefined;
   const watermark = d.watermark;
   if (
      watermark === undefined ||
      watermark.kind !== "dimension" ||
      !d.watermarkOrderable ||
      !isRenderableWatermarkType(watermark.malloyType) ||
      d.strategy === undefined
   ) {
      return undefined;
   }
   if (!capabilitiesOf(params.dialect).incrementalSourceRange) return undefined;
   // The DML engine must be one whose transactional apply is proven.
   if (!capabilitiesOf(params.dialect).incrementalTargetDml) {
      return undefined;
   }
   const mergeKeys = d.mergeKeys
      .filter((k) => k.kind === "dimension")
      .map((k) => k.name);
   if (mergeKeys.length !== d.mergeKeys.length) return undefined;
   // Backstop behind the publish-time refusal: a merge whose scope could not be
   // resolved must never be ISSUED. No lineage means a seed: slower, but correct.
   if (mergeKeys.length > 0 && d.scopeIncomplete) return undefined;
   return {
      physicalTableName: params.physicalTableName,
      connectionName: params.connectionName,
      sourceEntityId: params.sourceEntityId,
      watermarkName: watermark.name,
      watermarkType: watermark.malloyType,
      mergeKeys,
      scopeColumns: d.scopeColumns,
      strategy: d.strategy as IncrementalStrategy,
      ...(d.rollingWindow?.length ? { rollingWindow: d.rollingWindow } : {}),
      ...(d.lookback?.seconds ? { lookbackSeconds: d.lookback.seconds } : {}),
   };
}

/**
 * Decide this source's refresh: a delta to apply, a seed to fall back to, or
 * nothing to do.
 *
 * Degrades to a seed on any failure: a recorded boundary is a claim ABOUT a
 * warehouse table, so when they disagree the table wins.
 *
 * One exception: a CALLER-supplied boundary that no longer describes the source
 * it names (a moved `watermark=`, `merge_key=` or strategy, which create-time
 * validation cannot see) throws, because the API contract rejects an invalid
 * ledger entry rather than rebuilding around it. Facts about the TABLE (emptied,
 * unreadable, shape drift) seed in both modes.
 */
export async function planSourceRefresh(params: {
   context: IncrementalRunContext;
   lineage: IncrementalLineage;
   /**
    * Where the DML lands and how its rows are produced:
    * {@link warehouseDeltaTarget}. Its build SQL must be the MANIFEST-RESOLVED form, so a
    * chained source reads its upstream's materialized table; the raw form would
    * silently recompute the upstream.
    */
   target: DeltaTarget;
   /**
    * The source's compiled output columns, which the delta's DML names; the
    * seed's CTAS takes its columns from the same place. Order does not matter:
    * the DML names the same list on both sides of the INSERT (see deltaStatements).
    */
   columns: string[];
   /**
    * This source's `BuildInstruction.reseed`, OR-ed with the run-level
    * `reseed`, so one source can rebuild while the rest advance by delta.
    */
   reseed?: boolean;
   /** The source's name, for what the run reports about it. */
   sourceName?: string;
   /** The source's sourceID, whose upstream types are compared; absent, none are. */
   sourceID?: string;
}): Promise<IncrementalStep> {
   const { context, lineage, target } = params;
   const reseed = context.reseed || params.reseed === true;

   let ledgerEntry: RecordedBoundary | null = null;
   if (context.callerLedger) {
      // No fallback to the bound manifest for a table the caller omitted:
      // the echo is the whole ledger, and omitting an entry is how a host
      // forces a reseed. No entry means the ordinary `no_boundary` seed,
      // unless the caller sent one the controller dropped as malformed.
      ledgerEntry = context.callerLedger.get(recordedTableKey(lineage)) ?? null;
      // A stale entry's reason holds for its own connection's table; a
      // malformed entry's, whose connection may be unreadable, for the
      // table on any.
      const dropped =
         context.malformedCallerLedger?.get(
            droppedEntryKey(
               lineage.connectionName ?? "",
               lineage.physicalTableName,
            ),
         ) ??
         context.malformedCallerLedger?.get(
            droppedEntryKey(undefined, lineage.physicalTableName),
         );
      if (ledgerEntry === null && dropped !== undefined && !reseed) {
         return dropped.reasonCode
            ? {
                 mode: "seed",
                 reasonCode: dropped.reasonCode,
                 reason: `the supplied ledger entry for this table was stale (${dropped.defect}) and was dropped`,
              }
            : {
                 mode: "seed",
                 reasonCode: "ledger_entry_malformed",
                 reason: `the supplied ledger entry for this table was malformed (${dropped.defect}) and was dropped`,
              };
      }
   } else {
      // No echo: the boundary the committed manifest records, whole-field
      // (a caller's ledger, even one omitting this table, is never mixed
      // with it).
      ledgerEntry = context.boundLedger?.get(recordedTableKey(lineage)) ?? null;
   }
   // Keyed on the TARGET dialect, because the version floor is about where the
   // MERGE runs. Probed
   // only when it can matter: the version gates MERGE alone, and with no
   // recorded boundary the source seeds regardless.
   const postgresVersionNum =
      lineage.strategy === "merge" &&
      capabilitiesOf(target.dialect).mergeGatedByServerVersion &&
      ledgerEntry !== null
         ? await probeServerVersion(target.runner, target.dialect)
         : undefined;
   const upstream = coordinateWithParent({
      lineage,
      recorded: ledgerEntry,
      read: lastReadParent(context, lineage, ledgerEntry),
      step: lineage.parent
         ? context.parentSteps?.get(lineage.parent.address)
         : undefined,
   });
   if (upstream?.reseed?.overflow && lineage.parent) {
      logger.warn(
         "Rebuilding an incremental extension in full: its parent was " +
            "refreshed more often since it last read the parent's table " +
            "than the parent's ledger lists",
         {
            packageName: context.packageName,
            physicalTableName: lineage.physicalTableName,
            parentName: lineage.parent.name,
            listed: LEDGER_ADVANCES_CAP,
            code: MATERIALIZE_EXTENSION_GENERATION_UNPROVEN_CODE,
         },
      );
   }
   let step: IncrementalStep;
   try {
      step = await planIncrementalStep({
         target,
         lineage,
         ledgerEntry,
         forceRefresh: reseed,
         now: context.now,
         columns: params.columns,
         postgresVersionNum,
         ...(upstream ? { upstream } : {}),
      });
   } catch (err) {
      return {
         mode: "seed",
         reasonCode: "plan_error",
         reason: `the delta could not be planned (${errMessage(err)})`,
      };
   }
   // A build stamped on the table that is newer than the one the boundary
   // describes (a reseed, or a delta, landed and its manifest never reached
   // the ledger): the table no longer holds what the boundary says, so a
   // delta from it could write a key twice. Rebuilt in full instead.
   // A stamp that cannot be read proves nothing either way: rebuilt in full
   // too, never a delta trusted blind.
   const outgrown =
      step.mode === "delta" || step.mode === "skip"
         ? await stampAgainstLedger(target, lineage, ledgerEntry)
         : undefined;
   if (outgrown === "newer") {
      step = {
         mode: "seed",
         reasonCode: "table_rebuilt_since_ledger",
         reason:
            "the table's build stamp names a newer build than the one its recorded boundary describes",
      };
   } else if (outgrown === "unread") {
      step = {
         mode: "seed",
         reasonCode: "table_unreadable",
         reason:
            "the table's build stamp could not be read, so whether its recorded boundary still describes it is unknown",
      };
   }
   // A read that fails throws: the refresh fails, and the table's rows and its
   // record stay for the next one.
   if (
      (step.mode === "delta" || step.mode === "skip") &&
      params.sourceID !== undefined
   ) {
      step =
         (await typesAgainstRecord(
            context,
            lineage,
            ledgerEntry,
            params.sourceID,
         )) ?? step;
   }
   noteStep(context, lineage, ledgerEntry, step, params.sourceName);
   // A caller-supplied entry that does not describe its source is the caller's
   // error: fail the run rather than seed. Reachable only when a declaration
   // moved without moving the content address, which create-time validation
   // already checked.
   if (
      context.callerLedger &&
      step.mode === "seed" &&
      (step.reasonCode === "lineage_changed" ||
         step.reasonCode === "table_renamed")
   ) {
      throw new Error(
         `The supplied ledger entry for table "${lineage.physicalTableName}" ` +
            `was measured under a different definition of this source: ` +
            `${step.reason}. Delete the entry to rebuild the source, or set ` +
            `reseed.`,
      );
   }
   return step;
}

/**
 * The ledger extension key naming the generation of the build a boundary
 * describes (the entry's own `generation`): what the delta guard compares
 * the table's build stamp with.
 */
export const LEDGER_BUILT_GENERATION_KEY = "builtGeneration";

/**
 * The table's build stamp against the build `recorded` describes: `newer`
 * when the stamp names a newer build at this source's address, `unread`
 * when the stamp could not be read (the delta is not trusted: fail closed).
 * Undefined, and the delta trusted as before stamps, for a boundary that
 * names no build, a table with no stamp, or a target that reads none. A
 * boundary that names no build was written before 0.28.0, and is never
 * read for a 0.28.0 table: 0.28.0 re-addresses every stored table, so each
 * is rebuilt in full once on upgrade, and that build's boundary names it.
 */
export async function stampAgainstLedger(
   target: DeltaTarget,
   lineage: IncrementalLineage,
   recorded: RecordedBoundary | null,
): Promise<"newer" | "unread" | undefined> {
   const described = recorded?.extensions?.[LEDGER_BUILT_GENERATION_KEY];
   if (!target.readStamp || !isGeneration(described)) return undefined;
   const stamp = await target.readStamp();
   if (stamp === "unread") return "unread";
   return stamp !== undefined &&
      stamp.address === stampAddress(lineage.sourceEntityId) &&
      stamp.generation > described
      ? "newer"
      : undefined;
}

/**
 * Which build of its parent's table an extension's recorded boundary was
 * reached over: the caller's ledger entry's `parent`; standalone, the bound
 * manifest's record for the extension's address. Undefined for a source with
 * no parent, or when neither records it.
 */
function lastReadParent(
   context: IncrementalRunContext,
   lineage: IncrementalLineage,
   recorded: RecordedBoundary | null,
): LedgerParent | undefined {
   const parent = lineage.parent;
   if (!parent) return undefined;
   const echoed = recordedParent(recorded);
   if (echoed?.sourceEntityId === parent.address) return echoed;
   if (context.callerLedger) return undefined;
   return context.boundParentReads
      ?.get(lineage.sourceEntityId)
      ?.find((read) => read.sourceEntityId === parent.address);
}

/** A string extension key of an echoed ledger entry, when it is one. */
function stringKey(
   extensions: Readonly<Record<string, unknown>> | undefined,
   key: string,
): string | undefined {
   const value = extensions?.[key];
   return typeof value === "string" && value !== "" ? value : undefined;
}

/**
 * The `parent` extension key of an echoed ledger entry, when it has the
 * shape the publisher writes; anything else reads as absent (no record).
 */
function recordedParent(
   recorded: RecordedBoundary | null,
): LedgerParent | undefined {
   const raw = recorded?.extensions?.parent;
   if (typeof raw !== "object" || raw === null) return undefined;
   const p = raw as Record<string, unknown>;
   if (typeof p.sourceEntityId !== "string") return undefined;
   const text = (k: string) =>
      typeof p[k] === "string" ? { [k]: p[k] as string } : {};
   return {
      sourceEntityId: p.sourceEntityId,
      ...text("advancedBy"),
      ...text("builtAt"),
      ...(isGeneration(p.generation) ? { generation: p.generation } : {}),
      ...text("coveredThrough"),
      ...text("coveredThroughType"),
   };
}

/** The run that last changed a recorded boundary's table, when known. */
function recordedAdvancedBy(
   recorded: RecordedBoundary | null,
): string | undefined {
   return recorded ? stringKey(recorded.extensions, "advancedBy") : undefined;
}

/**
 * The run that last changed a table its refresh left in force: this run's,
 * for a delta or a rebuild; the recorded one, for a refresh that applied
 * nothing. Reported on the ledger entry (`advancedBy`).
 */
function advancedByOf(
   context: IncrementalRunContext,
   lineage: IncrementalLineage,
   did: "delta" | "full" | "none" | undefined,
): string | undefined {
   if (did !== "none") return context.materializationId;
   return context.skippedAdvancedBy?.get(lineage.sourceEntityId);
}

/**
 * The build an incremental source's step starts from, the one that last
 * wrote its table: the generation its recorded boundary's ledger names,
 * counted at the table's own address; for a ledger written before it named
 * one, the entry that records that boundary (its `ledger.advancedBy` is the
 * boundary's), the run's reference to the table before its bound manifest
 * entry.
 */
function priorBuildOf(
   context: IncrementalRunContext,
   lineage: IncrementalLineage,
   recorded: RecordedBoundary | null,
   priorAdvancedBy: string | undefined,
): BoundBuild | undefined {
   const generation = ledgerGeneration(recorded?.extensions);
   if (generation !== undefined) {
      return {
         generation,
         builtAddress: lineage.sourceEntityId,
         // The run that wrote it, so a read of another run's build is
         // never taken for it (incremental_upstream.ts, `readsBuild`).
         ...(priorAdvancedBy !== undefined
            ? {
                 // Only advancedBy: nothing reads the rest off a prior build.
                 ledger: {
                    advancedBy: priorAdvancedBy,
                 } as BoundBuild["ledger"],
              }
            : {}),
      };
   }
   return boundBuildsOf(context, lineage, priorAdvancedBy)[0];
}

/**
 * The entries of the source's table that describe the build `advancedBy`
 * left, the run's reference to it before its bound manifest entry.
 */
function boundBuildsOf(
   context: IncrementalRunContext,
   lineage: IncrementalLineage,
   advancedBy: string | undefined,
): BoundBuild[] {
   if (advancedBy === undefined) return [];
   return [
      context.referenceEntries?.get(lineage.sourceEntityId),
      context.boundEntries?.get(lineage.sourceEntityId),
   ].filter((e): e is BoundBuild => e?.ledger?.advancedBy === advancedBy);
}

/**
 * Keep a source's planned step for the extensions over it, and record an
 * extension rebuilt because no record named its parent's build it last read
 * (logged and warned, so a reseed on every run is not silent).
 */
function noteStep(
   context: IncrementalRunContext,
   lineage: IncrementalLineage,
   recorded: RecordedBoundary | null,
   step: IncrementalStep,
   sourceName: string | undefined,
): void {
   const priorAdvancedBy = recordedAdvancedBy(recorded);
   const priorBuild = priorBuildOf(context, lineage, recorded, priorAdvancedBy);
   const finding = context.priorMergeKeysNotUnique?.get(lineage.sourceEntityId);
   if (
      priorAdvancedBy !== undefined &&
      finding?.advancedBy === priorAdvancedBy
   ) {
      (context.boundIsPriorBuild ??= new Set()).add(lineage.sourceEntityId);
   }
   // The recorded entry, echoed or bound, carries its own history.
   const priorChain = recorded
      ? readAdvanceChain(recorded.extensions)
      : undefined;
   context.parentSteps?.set(lineage.sourceEntityId, {
      mode: step.mode,
      ...(recorded
         ? {
              prior: {
                 malloyType: recorded.coveredThroughType,
                 value: recorded.coveredThroughValue,
              },
           }
         : {}),
      ...(step.mode === "delta" ? { start: step.start } : {}),
      ...(priorChain ? { priorChain } : {}),
      ...(priorBuild ? { priorBuild } : {}),
   });
   if (step.mode === "skip" && priorAdvancedBy) {
      (context.skippedAdvancedBy ??= new Map()).set(
         lineage.sourceEntityId,
         priorAdvancedBy,
      );
   }
   // The build that last wrote the table, counted at its own address: what
   // a refresh that writes nothing keeps.
   if (
      step.mode === "skip" &&
      isGeneration(priorBuild?.generation) &&
      priorBuild?.builtAddress === lineage.sourceEntityId
   ) {
      (context.skippedGeneration ??= new Map()).set(
         lineage.sourceEntityId,
         priorBuild.generation,
      );
   }
   const parent = lineage.parent;
   if (
      parent &&
      step.mode === "seed" &&
      step.reasonCode === "upstream_generation_skipped" &&
      lastReadParent(context, lineage, recorded) === undefined
   ) {
      logger.warn(
         "Rebuilding an incremental extension in full: no record says which " +
            "build of its parent's table it last read",
         {
            packageName: context.packageName,
            physicalTableName: lineage.physicalTableName,
            parentName: parent.name,
            code: MATERIALIZE_EXTENSION_GENERATION_UNPROVEN_CODE,
         },
      );
      (context.unprovenGenerations ??= []).push({
         sourceName: sourceName ?? lineage.physicalTableName,
         sourceEntityId: lineage.sourceEntityId,
         parentName: parent.name,
      });
   }
}

/**
 * When a merge key's uniqueness is judged: after a full rebuild, after a
 * committed delta, or when a delta's statement guard rolled it back.
 */
type MergeKeyPhase = "rebuild" | "delta" | "rolled_back";

const MERGE_KEY_UNCHECKED: Record<
   Exclude<MergeKeyPhase, "rolled_back">,
   string
> = {
   rebuild:
      "Could not check a merge key's uniqueness after a full rebuild; " +
      "the next refresh will rebuild again",
   delta:
      "Could not check a merge key's uniqueness after a delta; the next " +
      "refresh will rebuild in full",
};

const MERGE_KEY_REPEATED =
   "An incremental source's merge_key= is not unique in its rows, so no " +
   "boundary is recorded and it is rebuilt in full until it is";
const MERGE_KEY_ROLLED_BACK =
   "An incremental source's merge_key= is not unique in its rows, " +
   "so its delta was rolled back and it is rebuilt in full";

/**
 * Logs and notes on the package what a merge-key check found, and answers
 * whether the key held. A check that failed, or a repeat, is false. Only the
 * rebuild notes a pass here: a delta's pass is noted with its other checks.
 */
function judgeMergeKey(
   found: { repeated: boolean; error?: string; errorCode?: string },
   args: {
      context: IncrementalRunContext;
      lineage: IncrementalLineage;
      phase: MergeKeyPhase;
      sourceName?: string;
   },
): boolean {
   const { context, lineage, phase } = args;
   const at = {
      packageName: context.packageName,
      ...(args.sourceName !== undefined ? { sourceName: args.sourceName } : {}),
      physicalTableName: lineage.physicalTableName,
   };
   if (found.error !== undefined && phase !== "rolled_back") {
      logger.warn(MERGE_KEY_UNCHECKED[phase], {
         ...at,
         code: found.errorCode,
      });
      context.noteIncrementalCheck?.(lineage.sourceEntityId, {
         check: "merge_key",
         outcome: "failed",
         errorCode: found.errorCode ?? "unknown",
      });
      // Unknown now, as the package warning says: no repeat to report.
      context.repeatedMergeKeys?.delete(lineage.sourceEntityId);
      noteMergeKeyChecked(context, lineage);
      return false;
   }
   if (found.repeated) {
      logger.warn(
         phase === "rolled_back" ? MERGE_KEY_ROLLED_BACK : MERGE_KEY_REPEATED,
         {
            ...at,
            code: INCREMENTAL_MERGE_KEY_NOT_UNIQUE_CODE,
            mergeKeys: lineage.mergeKeys,
         },
      );
      context.noteIncrementalCheck?.(lineage.sourceEntityId, {
         check: "merge_key",
         outcome: "not_unique",
      });
      (context.repeatedMergeKeys ??= new Set()).add(lineage.sourceEntityId);
      noteMergeKeyChecked(context, lineage);
      return false;
   }
   if (phase === "rebuild") notePassedMergeKey(context, lineage);
   return true;
}

/** Note on the package, and on the run, that a merge key held. */
function notePassedMergeKey(
   context: IncrementalRunContext,
   lineage: IncrementalLineage,
): void {
   context.noteIncrementalCheck?.(lineage.sourceEntityId, {
      check: "merge_key",
      outcome: "passed",
   });
   context.repeatedMergeKeys?.delete(lineage.sourceEntityId);
   noteMergeKeyChecked(context, lineage);
}

/** Note on the run that it checked a source's merge key, whatever it found. */
function noteMergeKeyChecked(
   context: IncrementalRunContext,
   lineage: IncrementalLineage,
): void {
   (context.checkedMergeKeys ??= new Set()).add(lineage.sourceEntityId);
}

/**
 * The manifest entry's `mergeKeyNotUnique` field: present when this run's
 * newest check of the source's `merge_key=` found a key repeated in its
 * rows (its delta rolled back, or its rebuilt table holding a key twice),
 * the finding the `incremental-merge-key-not-unique` warning names. A run
 * that did not check the key (a skip) carries the bound entry's forward when
 * it refreshed from the build that entry describes, so the warning stays
 * until a check passes; one whose check could not run
 * reports none, as the warning it raises instead says.
 */
export function mergeKeyNotUniqueFields(
   context: IncrementalRunContext | undefined,
   lineage: IncrementalLineage | undefined,
): { mergeKeyNotUnique: MergeKeyNotUnique } | Record<never, never> {
   if (!lineage || !context || lineage.strategy !== "merge") return {};
   const id = lineage.sourceEntityId;
   if (context.repeatedMergeKeys?.has(id)) {
      return { mergeKeyNotUnique: { mergeKeys: [...lineage.mergeKeys] } };
   }
   if (context.checkedMergeKeys?.has(id)) return {};
   // Only over the build the bound finding is of: a refresh from another
   // (a newer one a caller's ledger names) does not inherit it.
   if (!context.boundIsPriorBuild?.has(id)) return {};
   const carried = context.priorMergeKeysNotUnique?.get(id)?.finding;
   return carried ? { mergeKeyNotUnique: carried } : {};
}

/**
 * Whether a merge source's freshly rebuilt table holds each identity once
 * ({@link probeRepeatedKey}); always true for a range replace or a pair
 * table, whose delta does not match rows one to one. A repeat, or a check
 * that fails, is false: the caller records no boundary, so the source is
 * rebuilt in full again next run rather than merged into a table where one
 * delta row would rewrite every stored copy of its key.
 */
async function seededKeyIsUnique(params: {
   context: IncrementalRunContext;
   lineage: IncrementalLineage;
   quotedTablePath: string;
   runner: SqlRunner;
   dialect: string;
}): Promise<boolean> {
   const { context, lineage } = params;
   if (lineage.strategy !== "merge") return true;
   const found = await probeRepeatedKey(
      params.runner,
      params.dialect,
      params.quotedTablePath,
      lineageMatchColumns(lineage),
   );
   return judgeMergeKey(found, { context, lineage, phase: "rebuild" });
}

/**
 * Whether a committed merge left each identity it touched on one row, for a
 * dialect whose merge statement carries no key guard (Snowflake; see
 * mergeGuardedInStatement). Always true elsewhere, and for a range replace. A repeat, or a probe that fails, is false and noted on the
 * package, as after a full rebuild ({@link seededKeyIsUnique}).
 */
async function mergedKeyIsUnique(params: {
   context: IncrementalRunContext;
   lineage: IncrementalLineage;
   step: Extract<IncrementalStep, { mode: "delta" }>;
   target: DeltaTarget;
   sourceName: string;
}): Promise<boolean> {
   const { context, lineage, step, target } = params;
   if (
      lineage.strategy !== "merge" ||
      mergeGuardedInStatement(target.dialect)
   ) {
      return true;
   }
   const found = await probeRepeatedKeyInRange({
      runner: target.runner,
      dialect: target.dialect,
      quotedTablePath: target.quotedTablePath,
      matchNames: lineageMatchColumns(lineage),
      watermark: lineage.watermarkName,
      start: step.start,
      end: step.end,
   });
   return judgeMergeKey(found, {
      context,
      lineage,
      phase: "delta",
      sourceName: params.sourceName,
   });
}

/**
 * The boundary a completed SEED reached, by probing the table it wrote (see
 * {@link seedCoveredThrough}), for its manifest entry: undefined for a source
 * with no rows, so the next run seeds again, and for a merge source whose
 * table repeats a key ({@link seededKeyIsUnique}).
 */
export async function boundaryAfterSeed(params: {
   context: IncrementalRunContext;
   lineage: IncrementalLineage;
   quotedTablePath: string;
   runner: SqlRunner;
   dialect: string;
}): Promise<WatermarkBound | undefined> {
   // Not under the run's signal: the swap is done, so a cancelled read here
   // would leave no boundary and the next run would reseed.
   if (!(await seededKeyIsUnique(params))) return undefined;
   const boundary = await seedCoveredThrough(
      params.runner,
      params.dialect,
      params.lineage,
      params.quotedTablePath,
      params.context.now,
   );
   if (!boundary.bound) {
      if (boundary.error) {
         logger.warn(
            "Could not read a covered_through boundary after a full rebuild; " +
               "the next refresh will rebuild again",
            {
               packageName: params.context.packageName,
               physicalTableName: params.lineage.physicalTableName,
               // The code only: the error can quote the watermark value read.
               code: boundary.errorCode,
            },
         );
      }
      return undefined;
   }
   return boundary.bound;
}

/**
 * Apply the step a plan decided on and report what happened.
 *
 * Shared because the ORDER is load-bearing: the DML commits, and only then is the
 * boundary advanced. A boundary written first would claim coverage a failed DML
 * never delivered.
 *
 * A SEED is not applied here: it returns `applied: false` and the caller runs its
 * own full rebuild.
 *
 * @returns for the manifest entry: the apply duration (absent for a skip), the
 *   boundary now in force, and what the refresh DID.
 */
export async function applyIncrementalStep(params: {
   context: IncrementalRunContext;
   lineage: IncrementalLineage;
   step: IncrementalStep;
   target: DeltaTarget;
   sourceName: string;
}): Promise<{
   applied: boolean;
   durationMs?: number;
   coveredThrough?: WatermarkBound;
   /** The rule that placed `coveredThrough`. */
   markRule?: MarkRule | "unknown";
   refresh?: "delta" | "none";
   /** What the late-row check found below the delta (see reportLateRows). */
   lateRows?: LateRows;
}> {
   const { context, lineage, step, target } = params;
   const carried = context.priorLateRows?.get(lineage.sourceEntityId);
   if (step.mode !== "delta") {
      reportIncrementalStep({
         step,
         sourceName: params.sourceName,
         packageName: context.packageName,
         physicalTableName: lineage.physicalTableName,
      });
   }
   if (step.mode === "seed") {
      if (step.failedCheck) {
         context.noteIncrementalCheck?.(lineage.sourceEntityId, {
            ...step.failedCheck,
            outcome: "failed",
         });
      }
      return { applied: false };
   }
   if (step.mode === "skip") {
      // No duration (reported as null, not 0, which would skew the
      // build-duration series).
      return {
         applied: true,
         coveredThrough: step.coveredThrough,
         markRule: step.markRule ?? "unknown",
         refresh: "none",
         // Nothing was rebuilt, so what was missing still is.
         ...(carried ? { lateRows: carried } : {}),
      };
   }

   if (
      step.nullKeyProbe &&
      (await deltaHoldsNullKey(target.runner, step.nullKeyProbe))
   ) {
      throw new MergeKeyNullError(params.sourceName, lineage.mergeKeys);
   }
   // Last check before the table changes, as a full build checks before its
   // swap (database_build_strategy.ts): an abort that arrived while the delta
   // was planned or probed stops the run here, with the table and its boundary
   // as they were. One that arrives while the script runs can still commit.
   throwIfCancelled(target.runSignal ?? target.abortSignal);
   await target.beforeDelta?.({ start: step.start, end: step.end });
   // Again after the awaited checkpoint: a Snowflake script takes no abort
   // signal, so one that arrived during the write must stop it here.
   throwIfCancelled(target.runSignal ?? target.abortSignal);
   const startTime = performance.now();
   // One call, so the range replace's DELETE and INSERT commit or roll back
   // together (see deltaScript). A failure leaves the table and the boundary
   // as they were; the next run recomputes the same range.
   // A fenced run's epoch, checked and raised in the delta's transaction.
   const fence = transactsInScriptingBlock(target.dialect)
      ? undefined
      : await target.fence?.();
   try {
      await applyDeltaScript(
         target.runner,
         target.dialect,
         withFenceFirst(target.dialect, step.statements, fence),
         target.abortSignal,
      );
   } catch (err) {
      const stale = fence && fenceStaleOf(err, lineage.physicalTableName);
      if (stale) throw stale;
      if (lineage.strategy === "merge" && isMergeKeyNullFailure(err)) {
         throw new MergeKeyNullError(params.sourceName, lineage.mergeKeys);
      }
      const rolledBack = guardedSeed(err, lineage);
      if (!rolledBack) throw err;
      reportIncrementalStep({
         step: rolledBack,
         sourceName: params.sourceName,
         packageName: context.packageName,
         physicalTableName: lineage.physicalTableName,
      });
      if (rolledBack.reasonCode === "merge_key_not_unique") {
         judgeMergeKey(
            { repeated: true },
            {
               context,
               lineage,
               phase: "rolled_back",
               sourceName: params.sourceName,
            },
         );
      }
      return { applied: false };
   }
   // Committed: the reads after it finish, a stop no longer ending their
   // wait for a session (the scope's `waitSignal`), as a full build's after
   // its swap.
   enterSessionScope({ waitSignal: undefined });
   // A merge no statement guard checks (Snowflake) is checked after it
   // commits: a table left repeating a key records no boundary, so the next
   // run rebuilds it in full.
   if (!(await mergedKeyIsUnique({ ...params, step }))) {
      return {
         applied: true,
         durationMs: Math.round(performance.now() - startTime),
         refresh: "delta",
         ...(carried ? { lateRows: carried } : {}),
      };
   }
   // A committed delta passed every check its plan ran.
   if (lineage.strategy === "merge") notePassedMergeKey(context, lineage);
   context.noteIncrementalCheck?.(lineage.sourceEntityId, {
      check: "delta_types",
      outcome: "passed",
   });
   const durationMs = Math.round(performance.now() - startTime);
   reportDeltaApplied({
      packageName: context.packageName,
      sourceName: params.sourceName,
      physicalTableName: lineage.physicalTableName,
      durationMs,
   });
   // After the commit and the advance, and outside the apply's duration: the
   // check reads, never writes, and its failure costs only the report.
   const lateRows = target.abortSignal?.aborted
      ? carried
      : await reportLateRows({
           target,
           lineage,
           step,
           carried,
           sourceName: params.sourceName,
           packageName: context.packageName,
        });
   return {
      applied: true,
      durationMs,
      coveredThrough: step.coveredThrough,
      markRule: markRule(step.coveredThrough.malloyType),
      refresh: "delta",
      ...(lateRows ? { lateRows } : {}),
   };
}

/**
 * The full rebuild a delta that a guard in its own statements rolled back
 * calls for, or undefined when `err` is not such a guard's (and the run
 * fails as for any error):
 *
 *  - a merge whose delta repeats an identity (mergeKeyGuard): `merge_key=`
 *    is not unique in the source, so only a rebuild, which copies live's
 *    rows as they are, leaves the table equal to live.
 */
function guardedSeed(
   err: unknown,
   lineage: IncrementalLineage,
): Extract<IncrementalStep, { mode: "seed" }> | undefined {
   if (lineage.strategy === "merge" && isMergeKeyGuardFailure(err)) {
      return {
         mode: "seed",
         reasonCode: "merge_key_not_unique",
         reason:
            "the delta holds a merge_key= value more than once, so the key " +
            "is not unique in the source and no merge can leave the table " +
            "equal to it; the delta was rolled back",
      };
   }
   return undefined;
}

/**
 * Run the late-row check for a committed delta ({@link countLateRows}) and log
 * what it found, under {@link INCREMENTAL_LATE_ROWS_CODE}: the rows the source
 * holds just below the delta's lower bound that the stored table lacks, so the
 * table undercounts until a rebuild. The window's bounds are watermark values
 * from the data, so they ride the manifest entry, not the log.
 */
async function reportLateRows(params: {
   target: DeltaTarget;
   lineage: IncrementalLineage;
   step: Extract<IncrementalStep, { mode: "delta" }>;
   /** What earlier deltas found, carried until a rebuild. */
   carried: LateRows | undefined;
   sourceName: string;
   packageName: string;
}): Promise<LateRows | undefined> {
   const { lineage, step } = params;
   const found = await countLateRows({
      target: params.target,
      lineage,
      start: step.start,
      end: step.end,
      carried: params.carried,
   });
   const at = {
      packageName: params.packageName,
      sourceName: params.sourceName,
      physicalTableName: lineage.physicalTableName,
   };
   if (found.error !== undefined) {
      logger.warn("Could not check an incremental delta for late rows", {
         ...at,
         // The code only: the error can quote a watermark value.
         code: found.errorCode,
      });
      return found.lateRows;
   }
   if (found.lateRows && found.lateRows !== params.carried) {
      logger.warn(
         "An incremental source's table is missing rows stamped below its " +
            "delta's lower bound",
         {
            ...at,
            code: INCREMENTAL_LATE_ROWS_CODE,
            count: found.lateRows.count,
         },
      );
   }
   return found.lateRows;
}

/**
 * The manifest entry's `lateRows` field: what the late-row check found below
 * this run's delta, or nothing when it found nothing or did not run.
 */
function lateRowsFields(
   lateRows: LateRows | undefined,
): { lateRows: LateRows } | Record<never, never> {
   return lateRows ? { lateRows } : {};
}

/**
 * Log and count a SEED or a SKIP, so a silent downgrade to a full rebuild is
 * visible.
 *
 * A delta is reported on COMPLETION instead (see {@link reportDeltaApplied}), so
 * a planned delta that fails is not counted and the delta:seed ratio does not
 * read high exactly when the feature is failing.
 */
function reportIncrementalStep(params: {
   step: Extract<IncrementalStep, { mode: "seed" | "skip" }>;
   sourceName: string;
   packageName: string;
   physicalTableName: string;
}): void {
   const { step, sourceName, packageName, physicalTableName } = params;
   recordIncrementalStep(step.mode, step.reasonCode);
   // Warn: a seed's reason is the only signal that an incremental source is
   // quietly being rebuilt in full every run. A skip because no new data
   // arrived is the steady state of a schedule: info. The code only: the
   // free-text reason can quote a watermark boundary, which is a value from
   // the data, or a driver's error. The boundary in force is on the manifest
   // entry.
   const level =
      step.mode === "skip" && step.reasonCode === "not_advanced"
         ? "info"
         : "warn";
   logger[level](
      step.mode === "seed"
         ? "Rebuilding an incremental source in full"
         : "Skipping an incremental source's refresh",
      {
         packageName,
         sourceName,
         physicalTableName,
         reasonCode: step.reasonCode,
      },
   );
}

/**
 * Count and log a delta that COMMITTED. With {@link reportIncrementalStep}, every
 * step is reported exactly once. The range is not logged: its bounds are
 * watermark values, from the data. The boundary reached is on the manifest
 * entry.
 */
function reportDeltaApplied(params: {
   sourceName: string;
   packageName: string;
   physicalTableName: string;
   durationMs: number;
}): void {
   recordIncrementalStep("delta");
   logger.debug("Applied an incremental delta", params);
}

/**
 * What an incremental refresh DID to the table, as the manifest entry's field, or
 * nothing for a source not refreshed incrementally.
 *
 * Reported because it cannot be inferred: every delta-path fallback succeeds by
 * rebuilding. `none` names the do-nothing case so that absence has ONE meaning
 * (not refreshed incrementally); `ledger` cannot disambiguate, since an
 * incremental source over an empty table reports no boundary either.
 */
export function refreshFields(
   did: "delta" | "full" | "none" | undefined,
): { refresh: "delta" | "full" | "none" } | Record<never, never> {
   return did ? { refresh: did } : {};
}

/**
 * The manifest entry's `ledger` field: the boundary this refresh left in force,
 * self-contained (table, value, and the source definition it was measured under).
 * A caller that owns the ledger stores it and returns it verbatim in the next
 * run's `buildInstructions.ledger`.
 *
 * The ONLY place a boundary is reported, so it is emitted whoever owns the ledger
 * and on every path that leaves one in force (delta, seed, or skip).
 *
 * Empty when there is no boundary (a non-incremental or empty source), so the
 * spread adds no key rather than an explicit undefined.
 *
 * `extensions` are publisher-owned keys beyond the ones listed here, normally
 * {@link ledgerExtensionKeys}: the keys carried from the caller's echoed
 * entry, amended with the ones this run computed. The entry is opaque to hosts, which return it whole. A
 * known key always wins over an extension of the same name.
 */
export function ledgerFields(
   lineage: IncrementalLineage | undefined,
   bound: WatermarkBound | undefined,
   rule: MarkRule | "unknown",
   extensions?: Readonly<Record<string, unknown>>,
): { ledger: LedgerEntry } | Record<never, never> {
   if (!lineage || !bound) return {};
   return {
      ledger: {
         ...extensions,
         connectionName: lineage.connectionName,
         physicalTableName: lineage.physicalTableName,
         coveredThrough: bound.value,
         coveredThroughType: bound.malloyType,
         markRule: rule,
         watermark: lineage.watermarkName,
         ...(lineage.mergeKeys.length > 0
            ? { mergeKeys: lineage.mergeKeys }
            : {}),
         strategy: lineage.strategy,
         sourceEntityId: lineage.sourceEntityId,
         addressScheme: STORED_ADDRESS_SCHEME,
      },
   };
}

/**
 * The publisher's own extension keys on the ledger entry a run reports (see
 * {@link ledgerFields}'s `extensions`), the one way they are carried:
 *  - the keys this release does not know on the caller's echoed entry for
 *    the table, carried as sent, except when the run reads the bound manifest,
 *    the caller sent no entry, or the source is reseeded (its entry ignored);
 *  - amended with the keys this run computes, which never come from the
 *    echoed entry: `advancedBy`, the run that last changed the table;
 *    `generation`, the generation of the build that last wrote it (`written`,
 *    counted at its own address), and the same generation as
 *    `builtGeneration` on any refresh, the build the boundary describes
 *    ({@link LEDGER_BUILT_GENERATION_KEY}); its history since its last full rebuild
 *    (`seededGeneration` and `advances`); and on an incremental extension
 *    table `parent`, the build of its parent's table the boundary was
 *    reached over; and `upstreamTypes`, the upstream column types the run
 *    read live, which a delta or a skip found equal to those its table's last
 *    full build recorded. An echoed one is dropped when the run computes none, so a
 *    stale value is never reported again, and so is the run-keyed history
 *    (`seededBy`) a release before generations wrote.
 * A host stores and returns them with the rest of the entry.
 */
export function ledgerExtensionKeys(
   refresh:
      | { context: IncrementalRunContext; lineage: IncrementalLineage }
      | undefined,
   reseed: boolean | undefined,
   advancedBy: string | undefined,
   did: "delta" | "full" | "none" | undefined,
   written: number | undefined,
): Record<string, unknown> | undefined {
   const {
      advancedBy: _carriedAdvancedBy,
      parent: _carriedParent,
      generation: _carriedGeneration,
      seededGeneration: _carriedSeededGeneration,
      advances: _carriedAdvances,
      seededBy: _retiredSeededBy,
      [LEDGER_BUILT_GENERATION_KEY]: _carriedBuiltGeneration,
      [LEDGER_UPSTREAM_TYPES_KEY]: _carriedUpstreamTypes,
      ...carried
   } = carriedLedgerExtensions(refresh, reseed) ?? {};
   const generation = isGeneration(written) ? written : undefined;
   const parent = ledgerParentOf(refresh?.lineage);
   const chain = refresh
      ? nextAdvanceChain(refresh, did, generation)
      : undefined;
   const types =
      refresh &&
      refresh.context.upstreamTypesRead?.get(refresh.lineage.sourceEntityId);
   const keys: Record<string, unknown> = {
      ...carried,
      ...(types ? { [LEDGER_UPSTREAM_TYPES_KEY]: types } : {}),
      ...(advancedBy ? { advancedBy } : {}),
      // Only beside an advancedBy: a release before 0.28.0 that deltas
      // over an entry with one writes seededBy, which marks these keys as
      // no longer describing the table (domain/incremental.ts).
      ...(refresh && generation !== undefined && advancedBy
         ? { generation }
         : {}),
      ...(parent ? { parent } : {}),
      ...(chain && advancedBy
         ? {
              seededGeneration: chain.seededGeneration,
              advances: chain.advances,
           }
         : {}),
      // The build the boundary describes, which the delta guard compares
      // the table's build stamp with (stampAgainstLedger).
      ...(refresh && generation !== undefined
         ? { [LEDGER_BUILT_GENERATION_KEY]: generation }
         : {}),
   };
   return Object.keys(keys).length > 0 ? keys : undefined;
}

/**
 * A table's history since its last full rebuild after this run's refresh
 * (the ledger's `seededGeneration` and `advances`, domain/incremental.ts),
 * by the generation this run writes (`written`): a full rebuild starts it
 * over at `written`; a refresh that applied nothing keeps it; a delta
 * appends itself, from the generation its step started from to `written`,
 * keeping the newest {@link LEDGER_ADVANCES_CAP}. A delta over a recorded
 * history that does not end at the generation it started from (or none, an
 * entry from before these keys) starts one anchored at that generation, so
 * an extension that read earlier rebuilds rather than trusting it.
 * Undefined when nothing proves it.
 */
function nextAdvanceChain(
   refresh: { context: IncrementalRunContext; lineage: IncrementalLineage },
   did: "delta" | "full" | "none" | undefined,
   written: number | undefined,
): LedgerAdvanceChain | undefined {
   const { context, lineage } = refresh;
   if (did === "full") {
      return written === undefined
         ? undefined
         : { seededGeneration: written, advances: [] };
   }
   const step = context.parentSteps?.get(lineage.sourceEntityId);
   if (did === "none") return step?.priorChain;
   const from =
      step?.priorBuild?.builtAddress === lineage.sourceEntityId
         ? entryGeneration(step.priorBuild)
         : undefined;
   if (
      did !== "delta" ||
      from === undefined ||
      written === undefined ||
      written <= from ||
      !step?.start
   ) {
      return undefined;
   }
   const prior = step.priorChain;
   const last = prior?.advances.at(-1)?.generation ?? prior?.seededGeneration;
   const base: LedgerAdvanceChain =
      prior && last === from ? prior : { seededGeneration: from, advances: [] };
   return {
      seededGeneration: base.seededGeneration,
      advances: [
         ...base.advances,
         {
            from,
            generation: written,
            start: step.start.value,
            startType: step.start.malloyType,
         },
      ].slice(-LEDGER_ADVANCES_CAP),
   };
}

/**
 * The keys this release does not know on the caller's echoed entry for this
 * source's table, as sent: a fresh object. Undefined when the run reads the
 * bound manifest, the caller sent no entry for the table or one with no such
 * keys, or the source is reseeded, whose entry is ignored. Read through
 * {@link ledgerExtensionKeys}, which amends it.
 */
function carriedLedgerExtensions(
   refresh:
      | { context: IncrementalRunContext; lineage: IncrementalLineage }
      | undefined,
   reseed: boolean | undefined,
): Record<string, unknown> | undefined {
   if (!refresh || reseed || refresh.context.reseed) return undefined;
   const carried = refresh.context.callerLedger?.get(
      recordedTableKey(refresh.lineage),
   )?.extensions;
   return carried ? { ...carried } : undefined;
}

/**
 * The run's incremental context, or undefined when no source in the package
 * asked for an incremental refresh (the common case), leaving the build path
 * untouched.
 *
 * Resolved from the compiled plan because the declaration is read off the
 * compiled source's schema and query, which the wire plan does not carry.
 */
export function incrementalRunContext(
   compiled: RunPlan,
   run: {
      environmentId: string;
      packageName: string;
      materializationId: string;
      reseed: boolean;
      now: Date;
      /**
       * The caller-supplied ledger. Undefined means the bound manifest's
       * boundaries ({@link IncrementalRunContext.boundLedger}, set by the
       * run once it has read them); present (even empty), it is the whole
       * ledger for the run.
       */
      ledger: LedgerEntry[] | undefined;
      /** The caller's entries dropped as malformed; read only beside `ledger`. */
      malformedLedger?: MalformedLedgerEntry[];
   },
): IncrementalRunContext | undefined {
   // collectIncrementalDeclarations drops (and warns on) an unreadable
   // declaration, so that source builds full.
   const declarations: Record<string, IncrementalDeclaration> = {};
   for (const [sourceID, declaration] of Object.entries(
      collectIncrementalDeclarations(compiled.tables),
   )) {
      if (declaration.incremental) declarations[sourceID] = declaration;
   }
   if (Object.keys(declarations).length === 0) return undefined;
   const { ledger, malformedLedger, ...rest } = run;
   return {
      ...rest,
      declarations,
      parentSteps: new Map(),
      ...(ledger !== undefined
         ? { callerLedger: indexCallerLedger(ledger) }
         : {}),
      ...(ledger !== undefined && malformedLedger?.length
         ? { malformedCallerLedger: indexDroppedLedger(malformedLedger) }
         : {}),
   };
}

/**
 * Advance one source's serving table by a bounded delta, if that is what this
 * refresh should do.
 *
 * Returns the manifest entry when the table was advanced in place (or needed
 * nothing), and `undefined` to mean "rebuild it" via the caller's ordinary CTAS;
 * {@link reportIncrementalStep} logs and counts every such fallback.
 *
 * The DML runs on the SOURCE connection with the build's run options, so the
 * warehouse attributes a delta to the same unit of work as the seed.
 */
export async function refreshOneSourceIncrementally(params: {
   context: IncrementalRunContext;
   lineage: IncrementalLineage;
   persistSource: PersistSource;
   instruction: BuildInstruction;
   target: DeltaTarget;
   manifest: Manifest;
   /**
    * How the source read its stored upstreams (see
    * {@link upstreamReuseFromManifest}). Carried on every entry, since an
    * absent field reads as "no persisted upstream".
    */
   upstreamReuse: Pick<ManifestEntry, "upstreamReuse">;
   /** The table's connection, whose schema reader reads its columns back. */
   schemaReader?: TableSchemaReader;
}): Promise<ManifestEntry | undefined> {
   const { context, lineage, persistSource, instruction, target } = params;
   const sourceEntityId = instruction.sourceEntityId;

   const step = await planSourceRefresh({
      context,
      lineage,
      target,
      columns: deriveColumns(persistSource).map((c) => String(c.name)),
      reseed: instruction.reseed,
      sourceName: persistSource.name,
      sourceID: persistSource.sourceID,
   });
   const outcome = await applyIncrementalStep({
      context,
      lineage,
      step,
      target,
      sourceName: persistSource.name,
   });
   if (!outcome.applied) return undefined;
   // Committed: the reads below finish too. The clear inside
   // applyIncrementalStep does not reach this caller's scope.
   enterSessionScope({ waitSignal: undefined });

   // A delta or skip leaves the existing table serving; it must still enter the
   // build manifest, or a downstream source in this run would recompute it from
   // raw.
   params.manifest.update(sourceEntityId, {
      tableName: target.quotedTablePath,
   });
   // A database table's warehouse column types, read again as a full build
   // reads them (database_native_types.ts): the entry replaces the last
   // build's, and without them its big-integer columns would answer live.
   const nativeSchema = await capturedNativeSchema({
      run: target.runner,
      physicalTableName: target.logicalTablePath,
      dialect: target.dialect,
      sourceName: persistSource.name,
   });
   // Its columns, which every built entry carries, read as a full build
   // reads them (database_schema_capture.ts): a delta or a skip writes an
   // entry too. Never written without them.
   const schema = await builtTableSchema({
      ...(params.schemaReader ? { connection: params.schemaReader } : {}),
      physicalTableName: target.logicalTablePath,
      dialect: target.dialect,
      sourceName: persistSource.name,
      ...(nativeSchema?.length ? { nativeSchema } : {}),
      declared: persistSource,
   });
   if (!schema?.length) {
      throw new Error(
         `the columns of the table refreshed for ${persistSource.name} could not be read or derived, so no manifest entry is written for it`,
      );
   }
   type ReadConnection = Pick<ReadConnectionSource, "runSQL">;
   // Its column contract, read again after the delta: a delta writes in
   // place, outside any transaction, and never changes the column set, so a
   // read that fails fails the source after the write (the previous entry
   // understates the table's freshness, never its rows), and a retry reads
   // it again.
   const contract = await captureDatabaseContract({
      connection: {
         dialectName: target.dialect,
         runSQL: (sql, options) =>
            target.runner(sql, options) as ReturnType<ReadConnection["runSQL"]>,
      },
      tableName: target.logicalTablePath,
      physicalTableName: lineage.physicalTableName,
      declared: persistSourceDeclaredColumns(persistSource),
   });
   return {
      sourceEntityId,
      sourceName: persistSource.name,
      materializedTableId: instruction.materializedTableId,
      physicalTableName: lineage.physicalTableName,
      connectionName: persistSource.connectionName,
      realization: "COPY",
      ...params.upstreamReuse,
      contract,
      rowCount: null,
      buildDurationMs: outcome.durationMs ?? null,
      // applyDeltaScript returns no cost figure, even on backends that have one.
      queryCostBytes: null,
      // A delta reports where it advanced to; a skip, the boundary in force.
      ...ledgerFields(
         lineage,
         outcome.coveredThrough,
         outcome.markRule ?? "unknown",
         ledgerExtensionKeys(
            { context, lineage },
            instruction.reseed,
            advancedByOf(context, lineage, outcome.refresh),
            outcome.refresh,
            writtenGeneration(context, lineage, outcome.refresh, instruction),
         ),
      ),
      ...refreshFields(outcome.refresh),
      ...keptGenerationFields(context, lineage, outcome.refresh),
      ...lateRowsFields(outcome.lateRows),
      ...mergeKeyNotUniqueFields(context, lineage),
      schema,
      ...(nativeSchema?.length ? { nativeSchema } : {}),
   };
}

/**
 * The generation of the build that last wrote the table once this refresh
 * is done, as its entry names it: a delta's, the instruction's; a refresh
 * that applied nothing keeps the one before when proven
 * ({@link keptGenerationFields}), else takes the instruction's
 * (instructed_build.ts, `withInstructedGeneration`).
 */
function writtenGeneration(
   context: IncrementalRunContext,
   lineage: IncrementalLineage,
   did: "delta" | "none" | undefined,
   instruction: Pick<BuildInstruction, "generation">,
): number | undefined {
   return (
      keptGenerationFields(context, lineage, did).generation ??
      (isGeneration(instruction.generation)
         ? instruction.generation
         : undefined)
   );
}

/**
 * A refresh that applied nothing wrote no build: its entry keeps the
 * generation of the build that last wrote its table, when the bound entry
 * proves it ({@link IncrementalRunContext.skippedGeneration}).
 */
function keptGenerationFields(
   context: IncrementalRunContext,
   lineage: IncrementalLineage,
   did: "delta" | "none" | undefined,
): { generation?: number } {
   const kept =
      did === "none"
         ? context.skippedGeneration?.get(lineage.sourceEntityId)
         : undefined;
   return kept !== undefined ? { generation: kept } : {};
}

/**
 * The ledger entries a create dropped, as a run reads them
 * ({@link IncrementalRunContext.malformedCallerLedger}).
 */
export function indexDroppedLedger(
   dropped: readonly MalformedLedgerEntry[],
): NonNullable<IncrementalRunContext["malformedCallerLedger"]> {
   return new Map(
      dropped.map((m) => [
         droppedEntryKey(m.connectionName, m.physicalTableName),
         {
            defect: m.defect,
            ...(m.reasonCode ? { reasonCode: m.reasonCode } : {}),
         },
      ]),
   );
}

/**
 * A dropped ledger entry's key: its connection and table, or the table
 * alone (`connectionName` undefined) for an entry whose connection is not
 * known.
 */
function droppedEntryKey(
   connectionName: string | undefined,
   physicalTableName: string,
): string {
   return JSON.stringify([connectionName ?? null, physicalTableName]);
}
