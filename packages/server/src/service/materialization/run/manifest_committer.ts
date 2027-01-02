// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run manifest, from commit to serving ({@link ManifestCommitter}): it
 * records the manifest a build assembled on the run, auto-loads it into the
 * package's models, rebinds the package's loaded versions from the store, and
 * reads back the committed manifests a later run reuses tables from or
 * resolves references against. Also {@link referenceManifestToEntries}, a
 * host's reference manifest as entries. Called by the materialization service.
 *
 * Effects: writes the run store, reloads and rebinds package models, counts
 * each auto-load's outcome once. A load that fails or times out does not fail
 * the run; the run's record says what is served.
 */

import { errorCodeOf } from "../../../error_code";
import { withCompileReason } from "../../../model_compiles";
import { redactLocation, redactSecrets } from "../../../redaction";
import { boundNativeSchemaOf, boundSchemaOf } from "../stored_column_types";
import { logger } from "../../../logger";
import { recordAutoLoadOutcome, recordRebind } from "./run_telemetry";
import { errMessage } from "../../../utils";
import { parseEnvironmentName } from "../../core/identity";
import { resolveEnvironmentId } from "./resolve_environment";
import {
   newestIncrementalEntries,
   rebuiltSince,
   type WrittenGeneration,
   generationsRecordedBy,
   ServingReader,
   newestServingManifest,
   SUPERSEDED_TABLES_KEY,
} from "../domain/serving_line";
import {
   runStoreBindingResolverFor,
   withoutPassedKeyChecks,
} from "./run_history";
import type {
   MaterializationEnvironment,
   MaterializationHost,
   RunStore,
} from "../host";
import {
   BuildInstruction,
   BuildManifestResult,
   FreshnessManifest,
   ManifestEntry,
   ManifestLoadStep,
   ManifestReference,
   SourceFailure,
   entryDestination,
} from "../domain/types";
import { addressMoved } from "../domain/binding";
import type { PlannedExtract } from "../domain/extract_generation";
import { contractWithoutPassedKeys } from "../domain/column_contract";
import { entryGeneration, isGeneration, sameBuild } from "../domain/generation";
import { mayBeSameTable } from "../domain/physical_table";
import {
   fetchManifestEntries,
   MANIFEST_FETCH_TIMEOUT_MS,
   splitManifestEntries,
   type FetchedManifest,
} from "./manifest_loader";
import { type RunLifecycle } from "./run_lifecycle";
import { readRunHistory } from "./run_history";
import { RESUME_OF_KEY } from "./run_resume";

/**
 * What a run records when it reaches MANIFEST_FILE_READY about its manifest
 * load: metadata merged into the run's (`autoLoad`, and on a failure
 * `autoLoadStep` and `autoLoadError`), and on a failure the record's `error`.
 */
interface Served {
   metadata: Record<string, unknown>;
   error?: string;
}

/** Nothing to report: an orchestrated run, which loads nothing. */
const NOT_SERVED: Served = { metadata: {} };

/**
 * How long an auto-run waits for its manifest load before it settles as
 * MANIFEST_FILE_READY with `autoLoad: "failed"`, so a hung load cannot hold
 * the package's build slot until a restart.
 */
const AUTO_LOAD_TIMEOUT_MS = 10 * 60 * 1000;

/** What each failed step leaves serving, for the run's `error`. */
const NOT_SERVED_CONSEQUENCE: Record<ManifestLoadStep, string> = {
   reload:
      "the package's models were not recompiled with this run's tables until its next reload or restart (or, for a published version, a rebind from the store) binds this run's manifest",
   bind: "none of the run's tables are served, and what was served before still is, until the package's next reload or restart binds this run's manifest",
   timeout:
      "what the package serves is undecided until the load finishes, or its next reload or restart binds this run's manifest; a hung reload holds the package's lock until it returns, so the package's reloads, publishes and PATCHes wait (queries do not)",
};

/**
 * Whether a run may rebind its own version from the store once it is
 * MANIFEST_FILE_READY, given what its load recorded: not after a load that
 * timed out, which may still hold the version's lock, so the rebind would wait
 * on it and the run would never settle.
 */
export function rebindsOwnVersionAfter(
   served: Record<string, unknown> | undefined,
): boolean {
   return served?.autoLoadStep !== "timeout";
}

/** Count a run's load outcome once, when it is first decided. */
function recordServed(served: Served): void {
   if (served.metadata.autoLoad === "loaded") recordAutoLoadOutcome("success");
   else if (served.metadata.autoLoad === "failed") {
      recordAutoLoadOutcome("failed");
   }
}

/**
 * A load that did not take: the step, its error, and the record's `error`.
 * Exported for its spec.
 */
export function notServed(
   step: ManifestLoadStep,
   loadError: string,
   opts: { hostOwned?: boolean } = {},
): Served {
   // Read back by callers: no storage path in it.
   const error = redactSecrets(loadError);
   // A host-owned outcome serves none of the run's tables, and its error
   // says so: the step's consequence would contradict it.
   const consequence = opts.hostOwned
      ? ""
      : `; ${NOT_SERVED_CONSEQUENCE[step]}`;
   return {
      metadata: {
         autoLoad: "failed",
         autoLoadStep: step,
         autoLoadError: error,
      },
      error: `Built, but not served (${step}): ${error}${consequence}`,
   };
}

/**
 * The manifest at `manifestLocation`, read again, when it holds nothing the
 * bind would refuse: the bind's own entry check (`splitManifestEntries`, run
 * by the read) left no entry out. Best-effort: a failed read or a refused
 * entry drops the read, for the caller's snapshot.
 */
async function rereadBound(
   manifestLocation: string,
): Promise<FetchedManifest | undefined> {
   const named = redactLocation(manifestLocation);
   try {
      // Bounded as a bind's fetch is: a blackholed store must not hold the
      // run, and its build lane, until the SDK gives up.
      const read = await fetchManifestEntries(manifestLocation, {
         timeoutMs: MANIFEST_FETCH_TIMEOUT_MS,
      });
      if (read.skippedEntries?.length) {
         logger.warn(
            "Build upstream resolution: the bound manifest now holds an entry the bind refuses; using the manifest as bound",
            { manifestLocation: named, skipped: read.skippedEntries.length },
         );
         return undefined;
      }
      return read;
   } catch (err) {
      logger.warn(
         "Build upstream resolution: bound manifest fetch failed; ignoring",
         { manifestLocation: named, code: errorCodeOf(err) },
      );
      return undefined;
   }
}

/** The end of an extract's address, which is its entry's id. */
const EXTRACT_ID = /__x[0-9a-f]{16}$/;

/**
 * Leaves out of `carried` each extract's entry at an address its target has
 * left: the plan has the target at another one, as after its connection was
 * edited to lead to another database. No bind reads it, and beside the one the
 * run builds it would leave its target with two entries, which bind neither.
 * Never while the plan could not decide the target, whose bound generation is
 * the one that serves.
 */
function leaveOutMovedExtracts(
   carried: Record<string, ManifestEntry>,
   pkg: { getExtractPlan?(): readonly PlannedExtract[] },
): void {
   const ids = Object.keys(carried).filter((id) => EXTRACT_ID.test(id));
   const plan = ids.length > 0 ? (pkg.getExtractPlan?.() ?? []) : [];
   for (const id of ids) {
      const table = id.replace(EXTRACT_ID, "");
      const planned = plan.filter((p) => mayBeSameTable(p.table, table));
      if (
         planned.length > 0 &&
         planned.every((p) => !p.refusal && p.address !== id)
      ) {
         delete carried[id];
      }
   }
}

/**
 * A run's manifest, from commit to serving: it commits the manifest a build
 * assembled, binds it into the package models, rebinds every loaded slot of a
 * package from the store, and reads back the committed manifests a later run
 * reuses tables from or resolves references against.
 */
export class ManifestCommitter {
   constructor(
      private readonly deps: {
         repository: () => RunStore;
         host: MaterializationHost;
         lifecycle: RunLifecycle;
         /**
          * The package's table lock (`TableClaims.withTableLock`), under
          * which another run marks this one's entries superseded: the final
          * write re-reads and keeps those marks under it. Absent in tests
          * that drive one run.
          */
         withTableLock?: (
            environmentId: string,
            packageName: string,
            fn: () => Promise<void>,
         ) => Promise<void>;
      },
   ) {}

   private get repository(): RunStore {
      return this.deps.repository();
   }

   /**
    * Finalize a successful build: record the assembled manifest on the move to
    * MANIFEST_ROWS_READY, run `serve` (an auto-run's {@link autoLoad}), and
    * advance to MANIFEST_FILE_READY when it calls `finish`, with what it
    * reports merged into the metadata. `serve` calls `finish` under the
    * package's lock, after the load, so a caller that waits for
    * MANIFEST_FILE_READY and then queries is answered by the package this
    * run's manifest is loaded into, and no reload can bind an older manifest
    * in between. The caller supplies the per-run metadata; the build itself
    * happens before this.
    *
    * The readers that serve or reuse a run (the serving fold, boot restore,
    * skip-if-unchanged, the reclaimer's references) count MANIFEST_FILE_READY
    * runs only, so the manifest recorded at MANIFEST_ROWS_READY is not served
    * or reused until the final move. Those that mark a run's entries stale
    * (markSuperseded, markTablesGone) read every run with a manifest, and the
    * shared-table check counts a run that is loading its manifest. The record's metadata is left as it is until then, so its table
    * claims hold through the load; the final move keeps any superseded-table
    * mark another run left on it meanwhile. A run interrupted in between (a
    * crash) is settled FAILED when the store next opens, as one interrupted
    * while PENDING is (`failInterrupted`).
    *
    * A `serve` that throws, or does not call `finish` within
    * `serveTimeoutMs`, settles the run with `autoLoad: "failed"`, so a hung
    * load never holds the package's build slot.
    *
    * A stop that lands during `serve` does not cut it short (the caller marks
    * the run `stopIgnored`): the package may already serve the new tables.
    */
   async commit(
      id: string,
      entries: Record<string, ManifestEntry>,
      failures: Record<string, SourceFailure>,
      metadata: Record<string, unknown>,
      serve?: (finish: (served: Served) => Promise<void>) => Promise<void>,
      serveTimeoutMs: number = AUTO_LOAD_TIMEOUT_MS,
      /**
       * The final write lands only while the package's `latest` is
       * `version` (or unset), read in the same statement. When `latest` has
       * moved off it, nothing is written and `moved` runs instead; it
       * throws, and the run settles as the throw says.
       */
      whileLatest?: { version: string; moved: () => Promise<never> },
   ): Promise<Record<string, unknown>> {
      const manifest: BuildManifestResult = {
         builtAt: new Date().toISOString(),
         entries,
         // Omitted rather than {} on a clean run, matching earlier manifests.
         ...(Object.keys(failures).length > 0 ? { failures } : {}),
         strict: false,
      };
      const rowsReady = await this.deps.lifecycle.transition(
         id,
         "MANIFEST_ROWS_READY",
         { manifest },
      );
      // The first call writes; every later one (a late finish after a timeout,
      // the catch below, the trailing call) awaits that same write, so a write
      // that throws is rethrown to each of them and the run settles FAILED.
      let finishing: Promise<void> | undefined;
      let final: Served = NOT_SERVED;
      const finish = (served: Served = NOT_SERVED): Promise<void> => {
         if (finishing === undefined) {
            final = served;
            recordServed(served);
            finishing = finishOnce(served);
         }
         return finishing;
      };
      const finishOnce = async (served: Served): Promise<void> => {
         // Keep the superseded-table marks another run left on this record
         // while it was MANIFEST_ROWS_READY (markSuperseded, markHeldElsewhere),
         // read and written under the same table lock they are made under.
         // The one read of the record per finish, and under the lock: the
         // marks may have changed since MANIFEST_ROWS_READY.
         const write = async () => {
            const current = await this.repository.getMaterializationById(id);
            const superseded = current?.metadata?.[SUPERSEDED_TABLES_KEY];
            // The run it resumes: the final write replaces the metadata, so
            // it is carried over too.
            const resumeOf = current?.metadata?.[RESUME_OF_KEY];
            const record = {
               completedAt: new Date(),
               manifest,
               metadata: {
                  ...(resumeOf !== undefined
                     ? { [RESUME_OF_KEY]: resumeOf }
                     : {}),
                  ...metadata,
                  ...(superseded !== undefined
                     ? { [SUPERSEDED_TABLES_KEY]: superseded }
                     : {}),
                  ...served.metadata,
               },
               ...(served.error !== undefined ? { error: served.error } : {}),
            };
            if (whileLatest === undefined) {
               await this.deps.lifecycle.transition(
                  id,
                  "MANIFEST_FILE_READY",
                  record,
               );
            } else if (
               (await this.deps.lifecycle.transitionWhileLatest(
                  id,
                  "MANIFEST_FILE_READY",
                  record,
                  whileLatest.version,
               )) === null
            ) {
               await whileLatest.moved();
            }
         };
         if (this.deps.withTableLock && rowsReady) {
            await this.deps.withTableLock(
               rowsReady.environmentId,
               rowsReady.packageName,
               write,
            );
         } else {
            await write();
         }
      };
      if (serve) {
         let timer: ReturnType<typeof setTimeout> | undefined;
         const timedOut = new Promise<"timeout">((resolve) => {
            timer = setTimeout(() => resolve("timeout"), serveTimeoutMs);
         });
         try {
            const settled = await Promise.race([
               serve(finish).then(() => "served" as const),
               timedOut,
            ]);
            if (settled === "timeout") {
               await finish(
                  notServed(
                     "timeout",
                     `the manifest load did not finish within ${Math.round(serveTimeoutMs / 1000)}s`,
                  ),
               );
            }
         } catch (err) {
            // A load that threw before it finished; or the final write, which
            // this rethrows.
            await finish(notServed("reload", errMessage(err)));
         } finally {
            clearTimeout(timer);
         }
      }
      await finish();
      return final.metadata;
   }

   /**
    * Load a freshly produced manifest into the package's models so persist
    * references resolve to the materialized tables, and say how it went, for
    * the run's metadata: `autoLoad: "loaded"`, or `autoLoad: "failed"` with
    * `autoLoadError`. Run before the run reaches MANIFEST_FILE_READY
    * ({@link commit}). A failure does not fail the run, whose tables were
    * built: the package keeps serving what it served before, and the run
    * says so.
    */
   async autoLoad(
      environment: Pick<MaterializationEnvironment, "loadRunManifest">,
      packageName: string,
      entries: Record<string, ManifestEntry>,
      // The version the run built; undefined for an unversioned package.
      versionId?: string,
      // Records the run done, with what this reports; called under the
      // package's lock, after the load (see commit).
      finish: (served: Served) => Promise<void> = async () => {},
   ): Promise<void> {
      // Bound with each table's `dataAsOf`, which the run stamped
      // (freshness_stamp.ts); the bind holds it to its declarations.
      const manifestEntries: FreshnessManifest = {};
      for (const [sourceEntityId, entry] of Object.entries(entries)) {
         // Only database entries: a storage entry here would substitute a
         // table on the source's OWN connection, where it does not exist.
         // Storage entries serve via the bindings below.
         if (entry.physicalTableName && !entryDestination(entry)) {
            manifestEntries[sourceEntityId] = {
               tableName: entry.physicalTableName,
               // For dialect quoting at bind (bindDatabaseEntries): the
               // build CREATEd it quoted, so an unquoted read misses on a
               // case-folding engine.
               connectionName: entry.connectionName,
               // The columns a database build captured (v1 cutover), which
               // the served copy binds a v1 table with.
               ...boundSchemaOf(entry.schema),
               ...boundNativeSchemaOf(entry.nativeSchema),
               // The age its declarations' freshness is measured from;
               // the window, fallback and max are the declarations' alone,
               // stamped at bind (binding_lifecycle.ts).
               ...(entry.dataAsOf !== undefined
                  ? { dataAsOf: entry.dataAsOf }
                  : {}),
               // An incremental delta's late-row check, which the package
               // warning names (`incremental-late-rows`).
               ...(entry.lateRows ? { lateRows: entry.lateRows } : {}),
               // A repeated merge_key=, which the package warning names
               // (`incremental-merge-key-not-unique`) on every replica.
               ...(entry.mergeKeyNotUnique
                  ? { mergeKeyNotUnique: entry.mergeKeyNotUnique }
                  : {}),
               ...(entry.contract !== undefined
                  ? { contract: entry.contract }
                  : {}),
               ...(entry.builtAt ? { builtAt: entry.builtAt } : {}),
               // The build that last wrote its table.
               ...(isGeneration(entry.generation)
                  ? { generation: entry.generation }
                  : {}),
               // The address its build ran at: a bind declines it filed
               // under another (`address_moved`).
               ...(entry.builtAddress !== undefined
                  ? { builtAddress: entry.builtAddress }
                  : {}),
               ...(entry.addressScheme !== undefined
                  ? { addressScheme: entry.addressScheme }
                  : {}),
               // The stored tables its build read, as a load from the store
               // binds them (manifest_loader.ts): read admission judges a
               // column read through a query-shaped base by them.
               ...(entry.builtFrom?.length
                  ? { builtFrom: entry.builtFrom }
                  : {}),
            };
         }
      }
      await environment.loadRunManifest({
         packageName,
         versionId,
         database: manifestEntries,
         extracts: entries,
         commit: async (outcome) => {
            if (outcome.loaded) {
               logger.info("Auto-run: loaded manifest into package models", {
                  packageName,
                  entryCount: Object.keys(manifestEntries).length,
               });
               await finish({ metadata: { autoLoad: "loaded" } });
               return;
            }
            logger.warn(
               "Auto-run: failed to load manifest into package models",
               {
                  packageName,
                  step: outcome.step,
                  // The message is on the run's record (notServed).
               },
            );
            await finish(
               notServed(outcome.step, outcome.error, {
                  hostOwned: outcome.hostOwned,
               }),
            );
         },
      });
   }

   /**
    * Entries of the most recent successful (MANIFEST_FILE_READY) materialization
    * for this package, used for skip-if-unchanged. Excludes the in-flight run.
    * `reader` says whose runs count (see newestServingEntries): a published
    * version's, or the unversioned slot's.
    */
   async mostRecentEntries(
      ...of: Parameters<ManifestCommitter["mostRecentManifest"]>
   ): Promise<Record<string, ManifestEntry>> {
      return (await this.mostRecentManifest(...of)).entries;
   }

   /** The same entries, with the metadata of the run that committed them. */
   async mostRecentManifest(
      environmentId: string,
      packageName: string,
      excludeId: string,
      reader: ServingReader = {},
   ): Promise<ReturnType<typeof newestServingManifest>> {
      const list =
         (await readRunHistory(
            this.repository,
            environmentId,
            packageName,
            reader.owned !== undefined ? { version: reader.owned } : undefined,
         )) ?? [];
      return newestServingManifest(list, reader, excludeId);
   }

   /** See domain/serving_line.ts, `newestIncrementalEntries`. */
   async newestIncrementalEntries(
      environmentId: string,
      packageName: string,
      excludeId: string,
      reader: ServingReader = {},
   ): Promise<Record<string, ManifestEntry>> {
      const list =
         (await readRunHistory(
            this.repository,
            environmentId,
            packageName,
            reader.owned !== undefined ? { version: reader.owned } : undefined,
         )) ?? [];
      return newestIncrementalEntries(list, reader, excludeId);
   }

   /** See domain/serving_line.ts, `rebuiltSince`: over every run of the package. */
   async rebuiltSince(
      environmentId: string,
      packageName: string,
      excludeId: string,
   ): Promise<ReturnType<typeof rebuiltSince>> {
      const list =
         (await readRunHistory(this.repository, environmentId, packageName)) ??
         [];
      return rebuiltSince(list, excludeId);
   }

   /**
    * Every generation (domain/serving_line.ts, generationsRecordedBy) every
    * run of the package but `excludeId` recorded, whatever its status: its
    * write records', those of the targets a reclaim dropped, and those its
    * manifest names, committed or not, which a standalone run mints past.
    * With them, the package's generation marks: the highest any run record
    * named at each address, kept when the record is deleted. The marks
    * include `excludeId`'s own, so this is read before the run records any
    * generation (derivation comes before its targets are recorded). A run
    * deleted, archived or reclaimed takes its records with it, while the
    * table it wrote may still carry its build's stamp.
    */
   async writtenGenerations(
      environmentId: string,
      packageName: string,
      excludeId: string,
   ): Promise<WrittenGeneration[]> {
      const [list, marks] = await Promise.all([
         readRunHistory(this.repository, environmentId, packageName),
         this.repository.listStoredGenerationMarks?.(
            environmentId,
            packageName,
         ),
      ]);
      return [
         ...(list ?? [])
            .filter((m) => m.id !== excludeId)
            .flatMap((m) => generationsRecordedBy(m)),
         ...(marks ?? []),
      ];
   }

   /**
    * The entries a rebind binds, read as a package load reads them
    * (`runStoreBindingResolverFor`).
    */
   private boundEntries(
      environmentId: string,
      packageName: string,
      reader: ServingReader = {},
   ): Promise<Record<string, ManifestEntry>> {
      // Read fresh each time, under the slot's lock the caller holds: what a
      // rebind binds is the store as of the bind, not as of the run's start.
      return runStoreBindingResolverFor(this.repository, environmentId)(
         packageName,
         reader,
      );
   }

   /**
    * Fill the fields a thin reference cannot carry from this publisher's own
    * most recent manifest (the skip-if-unchanged cache). Caller-supplied fields
    * WIN: the orchestrator is authoritative across a stateless fleet. Mutates
    * `carried`. Best-effort: a lookup failure leaves references as supplied.
    */
   async resolveReferencesFromStore(
      carried: Record<string, ManifestEntry>,
      environmentId: string,
      packageName: string,
      excludeId: string,
      // Whose runs the references resolve against (see ServingReader).
      reader: ServingReader = {},
   ): Promise<void> {
      let cached: Record<string, ManifestEntry>;
      try {
         cached = await this.mostRecentEntries(
            environmentId,
            packageName,
            excludeId,
            reader,
         );
      } catch (err) {
         logger.warn(
            "Reference resolve-local lookup failed; using references as supplied",
            {
               packageName,
               code: errorCodeOf(err),
            },
         );
         return;
      }
      for (const [sourceEntityId, ref] of Object.entries(carried)) {
         const local = cached[sourceEntityId];
         if (!local) continue;
         // Local entry is the base; caller-supplied (defined) fields override it.
         // Its anchor is left out: the run stamps its own, and the caller's
         // reference supplies the carried table's.
         const { dataAsOf: _dataAsOf, ...unstamped } = local;
         const merged: ManifestEntry = withoutForeignBuild(
            { ...unstamped },
            ref,
            sourceEntityId,
         );
         for (const [key, value] of Object.entries(ref)) {
            if (value !== undefined) {
               (merged as Record<string, unknown>)[key] = value;
            }
         }
         carried[sourceEntityId] = merged;
      }
   }

   /**
    * The entries an orchestrated run starts from: its caller's upstream
    * references. A reference is an IDENTITY, not a full copy. Upstream
    * entries are filled in DESCENDING precedence from:
    *   1. the `referenceManifest` in this call;
    *   2. the package's BOUND manifest (a signed https one as the bind read
    *      it, any other read again from its location), which lets a worker
    *      that never built the upstream reuse its table;
    *   3. this worker's most recent local manifest.
    * Each fills the fields a reference omits (sourceName, schema). Each step
    * is best-effort: a fetch/read failure leaves the entries as they are. A
    * reference built at another address than its own (`address_moved`) seeds
    * nothing, and no bound entry stands in for it. Nor is an extract's entry
    * carried from any of them once its target has another address
    * ({@link leaveOutMovedExtracts}).
    */
   async seedFromReferences(
      referenceManifest: ManifestReference[] | undefined,
      pkg: {
         getReadableManifestLocation(): string | null;
         getExtractPlan?(): readonly PlannedExtract[];
      },
      snapshot: FetchedManifest | undefined,
      instructions: BuildInstruction[],
      store: {
         environmentId: string;
         packageName: string;
         excludeId: string;
         reader?: ServingReader;
      },
   ): Promise<Record<string, ManifestEntry>> {
      const carried = referenceManifestToEntries(referenceManifest);
      const gaps = await this.seedFromBoundManifest(
         carried,
         pkg,
         snapshot,
         instructions,
         movedReferences(referenceManifest),
      );
      if (Object.keys(carried).length > 0) {
         await this.resolveReferencesFromStore(
            carried,
            store.environmentId,
            store.packageName,
            store.excludeId,
            store.reader,
         );
      }
      // Last, so that what the caller or this worker's store holds stays.
      for (const [eid, { contract, builtFrom }] of Object.entries(gaps)) {
         const entry = carried[eid];
         carried[eid] = {
            ...entry,
            ...(entry.contract === undefined && contract ? { contract } : {}),
            ...(entry.builtFrom === undefined && builtFrom
               ? { builtFrom }
               : {}),
         };
      }
      leaveOutMovedExtracts(carried, pkg);
      return carried;
   }

   /**
    * Seed upstream reuse from the package's BOUND manifest, so a worker that
    * never built an upstream can still reuse its table. A manifest bound from
    * a signed link is recorded without its signature and cannot be read again,
    * so it seeds from `snapshot`, the manifest the bind fetched; any other
    * location, an ordinary https one included, is read again (and so is a
    * signed one with no snapshot), and the snapshot stands in for a read that
    * fails or holds an entry the bind refuses. A package whose content names a
    * manifest this server may not read has none to seed from
    * (Package.getReadableManifestLocation). Adds bound upstreams not already carried and fills gaps in thin
    * references; an explicit `referenceManifest` field always wins. Sources
    * this build produces are skipped, and so are the addresses in `declined`
    * (a reference the run declined, which the bound entry never stands in
    * for) and a bound entry whose `builtAddress` is not its key
    * (`address_moved`). Best-effort. Mutates `carried`.
    *
    * No key check that passed is seeded: the table may have been rebuilt in
    * place since the bind, and the check says nothing of its rows now. Answers
    * two facts of each database entry it seeded, which the caller fills in
    * where nothing else gives them: its `contract` (without one, no bind serves
    * the table) and its `builtFrom` (without it, a standalone run keeps the
    * table when an upstream it read was rebuilt).
    */
   async seedFromBoundManifest(
      carried: Record<string, ManifestEntry>,
      pkg: { getReadableManifestLocation(): string | null },
      snapshot: FetchedManifest | undefined,
      instructions: BuildInstruction[],
      declined: ReadonlySet<string> = new Set(),
   ): Promise<Record<string, Pick<ManifestEntry, "contract" | "builtFrom">>> {
      const gaps: Awaited<ReturnType<typeof this.seedFromBoundManifest>> = {};
      const manifestLocation = pkg.getReadableManifestLocation();
      if (!manifestLocation) return gaps;
      let fetched = snapshot?.credentialed ? snapshot : undefined;
      fetched ??= (await rereadBound(manifestLocation)) ?? snapshot;
      if (!fetched) return gaps;
      // Storage entries carry their full shape; database ones are rebuilt from
      // the tableName manifest.
      const bound = withoutPassedKeyChecks(fetched.extractEntries);
      for (const [eid, e] of Object.entries(fetched.tableNameManifest)) {
         if (!bound[eid]) {
            bound[eid] = {
               sourceEntityId: eid,
               physicalTableName: e.tableName,
               connectionName: e.connectionName,
               // Which build of an incremental table it is, for an extension
               // over it (incremental_upstream.ts).
               ...(e.builtAt ? { builtAt: e.builtAt } : {}),
               // The build that last wrote it, which a run that carries it
               // keeps.
               ...(e.generation !== undefined
                  ? { generation: e.generation }
                  : {}),
               // The address it was built at, held to its key below.
               ...(e.builtAddress !== undefined
                  ? { builtAddress: e.builtAddress }
                  : {}),
               ...(e.builtTargetTag !== undefined
                  ? { builtTargetTag: e.builtTargetTag }
                  : {}),
               ...(e.ledger ? { ledger: e.ledger } : {}),
               // How old its rows are, for an extract built over it.
               ...(e.dataAsOf ? { dataAsOf: e.dataAsOf } : {}),
               // Its columns, which every stored entry carries.
               ...(e.schema?.length ? { schema: e.schema } : {}),
               ...(e.nativeSchema?.length
                  ? { nativeSchema: e.nativeSchema }
                  : {}),
               // A repeated merge_key= its build found, so a run that does
               // not build it does not drop the warning every replica shows.
               ...(e.mergeKeyNotUnique
                  ? { mergeKeyNotUnique: e.mergeKeyNotUnique }
                  : {}),
            };
         }
      }
      const building = new Set(instructions.map((i) => i.sourceEntityId));
      for (const [eid, entry] of Object.entries(bound)) {
         if (building.has(eid) || declined.has(eid)) continue;
         if (addressMoved(eid, entry) !== undefined) {
            logAddressMoved("bound manifest entry", eid);
            continue;
         }
         const database = fetched.tableNameManifest[eid];
         if (database) {
            gaps[eid] = {
               contract: contractWithoutPassedKeys(
                  database.contract,
               ) as ManifestEntry["contract"],
               builtFrom: database.builtFrom,
            };
         }
         const existing = carried[eid];
         if (!existing) {
            carried[eid] = entry;
            continue;
         }
         // Explicit reference wins; the bound entry fills the gaps it left.
         const merged: ManifestEntry = withoutForeignBuild(
            { ...entry },
            existing,
            eid,
         );
         for (const [key, value] of Object.entries(existing)) {
            if (value !== undefined) {
               (merged as Record<string, unknown>)[key] = value;
            }
         }
         carried[eid] = merged;
      }
      return gaps;
   }

   /**
    * Rebind an auto-run's own version from the store when what it bound has
    * moved: a version first loaded while the run's manifest was loading read
    * the store before the run was MANIFEST_FILE_READY, so it bound the run
    * before. Called once the run is MANIFEST_FILE_READY. Best-effort, as
    * {@link rebindLoadedVersions} is.
    */
   async rebindOwnVersionIfMoved(
      environmentName: string,
      packageName: string,
      versionId: string,
   ): Promise<void> {
      try {
         const environment = await this.deps.host.getEnvironment(
            parseEnvironmentName(environmentName),
            false,
         );
         await withCompileReason("bind", () =>
            environment.rebindVersionFromStore(
               packageName,
               versionId,
               // Its own run just committed: nothing rewrites its tables now,
               // so a transient failure keeps it serving and retries.
               { onlyIfMoved: true, keepServingOnTransient: true },
            ),
         );
         recordRebind("store", "success");
      } catch (err) {
         recordRebind("store", "failed");
         logger.warn("Failed to rebind a run's own version", {
            packageName,
            versionId,
            code: errorCodeOf(err),
         });
      }
   }

   /**
    * Re-derive serve routing from the store for every loaded slot of a
    * package: its unversioned slot, or each loaded version. A version reads
    * the runs that own its tables (its own under `scope: version`, the
    * package's otherwise; see ownedVersionOf), and one bound to a host
    * manifest is left alone, as on load. `exceptVersion` skips the version a
    * caller has just bound itself. Best-effort per slot: answers whether
    * every slot rebound (or was taken out of service), so a caller can tell
    * that nothing loaded still reads what the store no longer names.
    */
   async rebindLoadedVersions(
      environmentName: string,
      packageName: string,
      exceptVersion?: string,
   ): Promise<boolean> {
      let environment: Awaited<
         ReturnType<MaterializationHost["getEnvironment"]>
      >;
      let environmentId: string;
      let slots: (string | undefined)[];
      try {
         environmentId = await resolveEnvironmentId(
            this.repository,
            environmentName,
         );
         environment = await this.deps.host.getEnvironment(
            parseEnvironmentName(environmentName),
            false,
         );
         const loaded = environment.getLoadedVersionIds(packageName);
         const versions = environment.getVersionService();
         slots =
            loaded.length > 0
               ? loaded
               : versions && (await versions.isVersioned(packageName))
                 ? [] // A versioned package with nothing loaded: nothing to rebind.
                 : [undefined];
      } catch (err) {
         recordRebind("store", "failed");
         logger.warn("Failed to rebind serve bindings", {
            packageName,
            code: errorCodeOf(err),
         });
         return false;
      }
      // Whether every slot now reads the store: a version that cannot be
      // rebound is taken out of service, which reads nothing old either.
      // Never kept serving on a transient error here: a run may rewrite the
      // shared tables it reads next.
      let rebound = true;
      for (const versionId of slots) {
         if (versionId !== undefined && versionId === exceptVersion) continue;
         if (versionId !== undefined) {
            // Read and bound under the version's lock; a version that cannot
            // be rebound is unloaded, and binds from the store when next read.
            await withCompileReason("bind", () =>
               environment.rebindVersionFromStore(packageName, versionId),
            );
            continue;
         }
         try {
            // Read and bound under the package's lock, which an unversioned
            // run is created under too: a run created before the read is
            // active, so the read binds no key check of a table it may be
            // rewriting (runStoreBindingResolverFor); one created after the bind
            // forgets what was bound before it writes.
            const read = async () => {
               const { tableNameManifest, extractEntries } =
                  splitManifestEntries(
                     await this.boundEntries(environmentId, packageName),
                     `rebind (package ${packageName})`,
                  );
               return {
                  database: tableNameManifest,
                  extracts: extractEntries,
               };
            };
            await withCompileReason("bind", () =>
               environment.rebindPackageFromStore(packageName, read),
            );
         } catch (err) {
            rebound = false;
            logger.warn(
               "Failed to rebind serve bindings (leaving current bindings; a " +
                  "reload/build will re-derive)",
               { packageName, versionId, code: errorCodeOf(err) },
            );
         }
      }
      recordRebind("store", rebound ? "success" : "failed");
      return rebound;
   }
}

/** Log a reference or bound entry no build reads: built at another address. */
function logAddressMoved(what: string, sourceEntityId: string): void {
   logger.warn(
      `Build upstream resolution: a ${what} names a table built at another content address than its own, so no build reads it and it is not carried`,
      { sourceEntityId, reason: "address_moved" },
   );
}

/**
 * The addresses of the references whose `builtAddress` is not their own
 * (`address_moved`): each names a table built for another definition, so it
 * neither seeds a build nor is carried, and nothing stands in for it.
 */
export function movedReferences(
   referenceManifest: ManifestReference[] | undefined,
): Set<string> {
   return new Set(
      (referenceManifest ?? [])
         .filter((ref) => addressMoved(ref.sourceEntityId, ref) !== undefined)
         .map((ref) => ref.sourceEntityId),
   );
}

/**
 * Project the caller's upstream reference manifest into the seed entry map
 * the instructed build consumes, keyed by sourceEntityId. The optional
 * `connectionName` lets the seed be dialect-quoted (see quoteSeedTablePath);
 * without it the seed is unquoted. A reference whose `builtAddress` is not
 * its key ({@link movedReferences}) is left out, and logged.
 */
export function referenceManifestToEntries(
   referenceManifest: ManifestReference[] | undefined,
): Record<string, ManifestEntry> {
   const entries: Record<string, ManifestEntry> = {};
   for (const ref of referenceManifest ?? []) {
      if (addressMoved(ref.sourceEntityId, ref) !== undefined) {
         logAddressMoved("manifest reference", ref.sourceEntityId);
         continue;
      }
      entries[ref.sourceEntityId] = {
         sourceEntityId: ref.sourceEntityId,
         physicalTableName: ref.physicalTableName,
         connectionName: ref.connectionName,
         // What the altered-upstream check compares the table against
         // (database_column_read.ts, movedSinceBuild).
         ...(ref.nativeSchema ? { nativeSchema: ref.nativeSchema } : {}),
         // How fresh it is, for a downstream with a freshness window.
         ...(ref.dataAsOf ? { dataAsOf: ref.dataAsOf } : {}),
         // Which build of it a downstream's builtFrom names.
         ...(ref.builtAt ? { builtAt: ref.builtAt } : {}),
         // Its generation, as the host echoed it: which build of it a
         // downstream's builtFrom, and an extract's upstream, name.
         ...(ref.generation !== undefined
            ? { generation: ref.generation }
            : {}),
         // The address it was built at (its own), carried onto the run's
         // manifest with the entry.
         ...(typeof ref.builtAddress === "string"
            ? { builtAddress: ref.builtAddress }
            : {}),
         // Its column contract, as the host stored it.
         ...(ref.contract !== undefined ? { contract: ref.contract } : {}),
         // Its ledger entry, as the host stored it: which build of the table
         // it is, and its history since its seed, for an incremental
         // extension over it (incremental_upstream.ts). Over the bound
         // manifest's and this worker's, as every reference field is.
         ...(ref.ledger ? { ledger: ref.ledger } : {}),
      };
   }
   return entries;
}

/**
 * `base`, the entry filed at `address`, without the facts that name one
 * build of the table when `ref` names another: its `ledger`, its `builtAt`,
 * its `mergeKeyNotUnique` (a finding of
 * one build of one table), its `builtAddress`, its `builtTargetTag` and its
 * `generation`. The
 * merged entry would otherwise carry one build's boundary beside another's
 * generation, and an extension over it would read that boundary as the build
 * it is (incremental_upstream.ts). Builds are compared by generation at the
 * address they count at (domain/generation.ts, `sameBuild`), a reference that
 * names none only by the clock-era facts it carries: another `builtAt`, or a
 * ledger entry another run (or no named run) advanced. Another table or
 * connection is never the same build either.
 */
function withoutForeignBuild(
   base: ManifestEntry,
   ref: ManifestEntry,
   address: string,
): ManifestEntry {
   const out = { ...base };
   const otherBuild =
      entryGeneration(ref) !== undefined
         ? !sameBuild({ entry: base, at: address }, { entry: ref, at: address })
         : unnumberedOtherBuild(base, ref);
   // What `ref` names of its own build replaces these as it is merged over.
   if (otherBuild) {
      delete out.ledger;
      delete out.builtAt;
   }
   const otherTable =
      (ref.physicalTableName !== undefined &&
         ref.physicalTableName !== base.physicalTableName) ||
      (ref.connectionName !== undefined &&
         ref.connectionName !== base.connectionName);
   if (otherBuild || otherTable) {
      delete out.mergeKeyNotUnique;
   }
   // Another table's columns are not this one's: a reference that names
   // another table and no schema leaves the entry for the carried-schema
   // read to fill, never paired with the bound table's columns.
   if (otherTable) {
      delete out.schema;
      delete out.nativeSchema;
   }
   // The address `base`'s table was built at says nothing of another table
   // or another build: left unknown, as the reference left it, rather than
   // claimed for a table whose build never supplied it.
   if (otherTable || otherBuild) {
      delete out.builtAddress;
      delete out.builtTargetTag;
      delete out.generation;
   }
   return out;
}

/**
 * Whether a reference that names no generation names another build than
 * `base`, by the facts it does carry: another `builtAt`, or a ledger entry
 * another run (or no named run) advanced.
 * deprecation:stored-entry-without-generation
 */
function unnumberedOtherBuild(
   base: ManifestEntry,
   ref: ManifestEntry,
): boolean {
   const otherBuiltAt =
      ref.builtAt !== undefined && ref.builtAt !== base.builtAt;
   const otherAdvance =
      ref.ledger !== undefined &&
      (ref.ledger.advancedBy === undefined ||
         ref.ledger.advancedBy !== base.ledger?.advancedBy);
   return otherBuiltAt || otherAdvance;
}
