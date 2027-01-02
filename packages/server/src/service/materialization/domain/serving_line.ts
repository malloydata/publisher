// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The serving line: which of a package's runs a reader serves from, and which
 * tables a run's metadata says it writes or has made stale.
 *
 * Surface: the reader (`ServingReader`, `servingReaderOf`, `ownedVersionOf`),
 * the run metadata keys and their readers, and the folds over a run history
 * (`newestServingEntries`, `newestIncrementalEntries`). Invariant: total
 * functions of the runs they are given, which are any records with a run's
 * shape (`RunRecord`). Effects: none; the history is read in
 * run/run_history.ts.
 */

import { leafKey } from "./physical_table";
import { entryGeneration, generationAddress, isGeneration } from "./generation";
import {
   entryDestination,
   type BuildManifestResult,
   type ManifestEntry,
   type MaterializationStatus,
} from "./types";

/** What these rules read off a run: a run record's shape, whatever stores it. */
export interface RunRecord {
   id: string;
   status: MaterializationStatus;
   manifest: BuildManifestResult | null;
   metadata: Record<string, unknown> | null;
   /** The package version the run built; null for a package with none. */
   version: string | null;
   /** `auto` or `orchestrated`, read from its column. */
   mode: string | null;
   /** `version` or `package`, read from its column. */
   scope: string | null;
   completedAt: Date | null;
   createdAt: Date;
}

/**
 * Who owns the tables a published version's materializations build, decided
 * by the `materialization.scope` that version was published with:
 *
 *  - `scope: "version"`: each version owns its tables. A self-assigned name
 *    shows the version (domain/table_name.ts), reuse and the serve binding
 *    read only that version's runs, and archiving the version reclaims them.
 *  - `scope: "package"` (the default): the versions share the package's
 *    tables, under unchanged names. Each version binds only the tables its own
 *    definition built (the serve binding checks the content address).
 *
 * An unversioned package is neither: its runs are the package's, as they were
 * before versions existed.
 */

/** What these rules read off a loaded package. */
interface ScopedPackage {
   getVersionId(): string | undefined;
   getPackageMetadata(): { scope?: string | null };
   /**
    * `getPackageMetadata().scope`, without building the rest of the
    * metadata (its warnings pass); read in its place when present.
    */
   getMaterializationScope?(): string | null | undefined;
}

/**
 * The version whose own runs a loaded package builds and serves from: its
 * version, for a version published with `scope: version`; undefined when it
 * reads the package's shared runs (`scope: package`, or unversioned).
 */
export function ownedVersionOf(pkg: ScopedPackage): string | undefined {
   const version = pkg.getVersionId();
   if (version === undefined) return undefined;
   const scope = pkg.getMaterializationScope
      ? pkg.getMaterializationScope()
      : pkg.getPackageMetadata().scope;
   return scope === "version" ? version : undefined;
}

/**
 * Whether a run built tables one version owns: a run of a `scope: version`
 * version. Never read as one of the package's shared runs.
 */
export function isVersionOwnedRun(
   m: Pick<RunRecord, "version" | "scope">,
): boolean {
   return m.version !== null && m.scope === "version";
}

/**
 * Who reads a package's runs: a published version (`versionId`), which under
 * `scope: version` reads only its own runs (`owned`), or the package's
 * unversioned slot (neither).
 */
export interface ServingReader {
   versionId?: string;
   owned?: string;
}

/** The reader a loaded package is. */
export function servingReaderOf(pkg: ScopedPackage): ServingReader {
   const versionId = pkg.getVersionId();
   if (versionId === undefined) return {};
   return { versionId, owned: ownedVersionOf(pkg) };
}

/**
 * The run metadata key of which file declares each table of the run's manifest
 * (run/left_out.ts). The server's own: no API answers it.
 */
export const TABLE_OWNERS_KEY = "tableOwners";

/**
 * Where a run records the tables of other runs it has made stale: an auto-run
 * of a `scope: package` version marks, on every older run, the entries for the
 * shared tables it is about to rebuild, before it builds them. Whatever then
 * happens to this run (it commits, fails, or its record is deleted), those
 * tables no longer hold what the older entries say, so they are never read
 * again.
 */
export const SUPERSEDED_TABLES_KEY = "supersededTables";

/**
 * Where a published version's run records the tables it writes, once they are
 * known: at its start for a run with instructions, before it builds for an
 * auto-run, whether its tables are shared or its version's own. Two active
 * runs never write one table.
 */
export const WRITES_TABLES_KEY = "writesTables";

/**
 * Where a run records the tables it writes, one {@link WriteRecord} each:
 *
 * - before it builds, for an auto-run of a `scope: version` version, every
 *   table it writes (a target). Its manifest names the tables only once it
 *   commits, so this is what lets the version's archive reclaim the tables
 *   of a run that failed or was cancelled part-way;
 * - just before a full rebuild of an incremental table swaps in
 *   (`rebuilt`). A run that swapped its rebuild in and then stopped before
 *   its manifest committed leaves the table holding rows no committed
 *   boundary describes (a merge seed may even hold a key twice), while the
 *   boundary in force is still the older entry's. Read on every run,
 *   whatever its status ({@link rebuiltSince}), so no delta starts from a
 *   boundary written before a rebuild of its table.
 *
 * Each names the generation it writes, which a standalone run's minter reads
 * so a generation a run swapped in and never committed is not minted again.
 */
export const WRITES_KEY = "writes";

/**
 * Where a release before {@link WRITES_KEY} kept them: `reseededTables`
 * (`{ table, at }`, `at` an ISO time) and `writesTargets` (a target without
 * a generation). Still read, so what a run an earlier release recorded is
 * honoured; a write of the run's records folds its targets into
 * {@link WRITES_KEY} and leaves its reseeds as they were. A rebuild is still
 * written to `reseededTables` too ({@link withRebuiltRecord}), for a 0.27.x
 * reader after a rollback.
 */
const LEGACY_RESEEDS_KEY = "reseededTables";
const LEGACY_TARGETS_KEY = "writesTargets";

/** A table a run writes, as {@link WRITES_KEY} records it. */
export interface WriteRecord {
   /** The content address the table is built at. */
   sourceEntityId: string;
   physicalTableName: string;
   connectionName: string;
   storageDestinationName?: string;
   /** The generation the run writes there, counted at `sourceEntityId`. */
   generation?: number;
   /** Recorded just before a full rebuild of an incremental table swapped in. */
   rebuilt?: true;
   /** A later release's mark of a table its ingest fills ({@link isIngestedTable}). */
   dlt?: unknown;
}

/** A target {@link WriteRecord}: no `rebuilt` mark. */
export type WriteTarget = Omit<WriteRecord, "rebuilt">;

/** Every {@link WriteRecord} a run's metadata records, each well-formed, in order. */
export function writeRecordsIn(
   metadata: Record<string, unknown> | null,
): WriteRecord[] {
   const records = metadata?.[WRITES_KEY];
   const out = Array.isArray(records) ? records.filter(isWriteRecord) : [];
   return [...legacyWriteRecords(metadata), ...out];
}

/** The targets a run recorded before it built: its records not `rebuilt`. */
export function writeTargetsIn(
   metadata: Record<string, unknown> | null,
): WriteTarget[] {
   return writeRecordsIn(metadata).filter((r) => r.rebuilt !== true);
}

/**
 * `metadata` with its targets replaced by `targets` and its `rebuilt`
 * records kept: what a write of the targets stores.
 */
export function withWriteTargets(
   metadata: Record<string, unknown> | null,
   targets: readonly WriteTarget[],
): Record<string, unknown> {
   const { [LEGACY_TARGETS_KEY]: _legacyTargets, ...rest } = metadata ?? {};
   const records: WriteRecord[] = [
      ...targets,
      ...writeRecordsIn(metadata).filter((r) => r.rebuilt === true),
   ];
   if (records.length === 0) {
      const { [WRITES_KEY]: _none, ...without } = rest;
      return without;
   }
   return { ...rest, [WRITES_KEY]: records };
}

/** `metadata` with `record` appended to its write records. */
export function withWriteRecord(
   metadata: Record<string, unknown> | null,
   record: WriteRecord,
): Record<string, unknown> {
   const { [LEGACY_TARGETS_KEY]: _legacyTargets, ...rest } = metadata ?? {};
   return { ...rest, [WRITES_KEY]: [...writeRecordsIn(metadata), record] };
}

/**
 * `metadata` with a `rebuilt` record of `record`'s table appended, and the
 * same rebuild appended to `reseededTables` as `{ table, at }` (`at` the ISO
 * time of `now`, the caller's clock: domain/ reads none), the shape a
 * 0.27.x server reads (v0.27.3 domain/serving_line.ts `reseedsIn`).
 *
 * `reseededTables` is written for 0.27.x readers so a rollback below 0.28
 * does not append onto a reseeded table; remove when 0.27.x is no longer a
 * supported rollback target (deprecation:reseeded-tables-write). This
 * release reads a rebuild through its `rebuilt` record, never through the
 * copy ({@link rebuiltSince}).
 */
export function withRebuiltRecord(
   metadata: Record<string, unknown> | null,
   record: WriteTarget,
   now: Date,
): Record<string, unknown> {
   const written = withWriteRecord(metadata, { ...record, rebuilt: true });
   const kept = metadata?.[LEGACY_RESEEDS_KEY];
   return {
      ...written,
      [LEGACY_RESEEDS_KEY]: [
         ...(Array.isArray(kept) ? kept : []),
         { table: record.physicalTableName, at: now.toISOString() },
      ],
   };
}

function isWriteRecord(r: unknown): r is WriteRecord {
   if (typeof r !== "object" || r === null) return false;
   const w = r as Record<string, unknown>;
   return (
      typeof w.sourceEntityId === "string" &&
      typeof w.physicalTableName === "string" &&
      typeof w.connectionName === "string" &&
      (w.storageDestinationName === undefined ||
         typeof w.storageDestinationName === "string") &&
      (w.generation === undefined || isGeneration(w.generation)) &&
      (w.rebuilt === undefined || w.rebuilt === true)
   );
}

/**
 * Where a run keeps the generation of each target a reclaim dropped and
 * forgot (`{ address, generation }`): the table is gone, but its number was
 * written, so a standalone run's minter still mints past it.
 */
const FORGOTTEN_GENERATIONS_KEY = "forgottenGenerations";

/** A generation a run wrote at an address. */
export interface WrittenGeneration {
   address: string;
   generation: number;
}

/**
 * Every generation a run's metadata says it wrote: its write records' and
 * those of the targets a reclaim forgot ({@link withForgottenGenerations}).
 */
export function writtenGenerationsIn(
   metadata: Record<string, unknown> | null,
): WrittenGeneration[] {
   const dropped = metadata?.[FORGOTTEN_GENERATIONS_KEY];
   return [
      ...writeRecordsIn(metadata).flatMap((r) =>
         r.generation !== undefined
            ? [{ address: r.sourceEntityId, generation: r.generation }]
            : [],
      ),
      ...(Array.isArray(dropped)
         ? dropped.filter(
              (d): d is WrittenGeneration =>
                 typeof d === "object" &&
                 d !== null &&
                 typeof (d as WrittenGeneration).address === "string" &&
                 isGeneration((d as WrittenGeneration).generation),
           )
         : []),
   ];
}

/**
 * Every generation `run` recorded: those its metadata says it wrote
 * ({@link writtenGenerationsIn}) and those its manifest names, at the
 * address each entry's table was built at (generationAddress; an entry that
 * names none is counted nowhere, as the minter counts it). A commit replaces
 * the run's write records with its manifest, so a committed generation is
 * known only there, and the newest manifest no longer names an address that
 * left it.
 */
export function generationsRecordedBy(
   run: Pick<RunRecord, "manifest" | "metadata">,
): WrittenGeneration[] {
   return [
      ...writtenGenerationsIn(run.metadata),
      ...Object.values(run.manifest?.entries ?? {}).flatMap((entry) => {
         const address = generationAddress(entry);
         const generation = entryGeneration(entry);
         return address === undefined || generation === undefined
            ? []
            : [{ address, generation }];
      }),
   ];
}

/**
 * `metadata` keeping the generation of each of `forgotten`, targets a
 * reclaim dropped and is about to forget, so the number outlives the record.
 */
export function withForgottenGenerations(
   metadata: Record<string, unknown> | null,
   forgotten: readonly WriteTarget[],
): Record<string, unknown> {
   const added = forgotten.flatMap((t) =>
      t.generation !== undefined
         ? [{ address: t.sourceEntityId, generation: t.generation }]
         : [],
   );
   if (added.length === 0) return { ...(metadata ?? {}) };
   const kept = metadata?.[FORGOTTEN_GENERATIONS_KEY];
   return {
      ...(metadata ?? {}),
      [FORGOTTEN_GENERATIONS_KEY]: [
         ...(Array.isArray(kept) ? kept : []),
         ...added,
      ],
   };
}

/** The targets a release before {@link WRITES_KEY} recorded, as they were. */
function legacyWriteRecords(
   metadata: Record<string, unknown> | null,
): WriteRecord[] {
   const targets = metadata?.[LEGACY_TARGETS_KEY];
   return Array.isArray(targets) ? targets.filter(isWriteRecord) : [];
}

/** The full rebuilds a release before {@link WRITES_KEY} recorded. */
function legacyReseedsIn(
   metadata: Record<string, unknown> | null,
): { table: string; at: number }[] {
   const reseeds = metadata?.[LEGACY_RESEEDS_KEY];
   if (!Array.isArray(reseeds)) return [];
   return reseeds.flatMap((r) => {
      const { table, at } = (r ?? {}) as { table?: unknown; at?: unknown };
      const time = typeof at === "string" ? Date.parse(at) : NaN;
      return typeof table === "string" && !Number.isNaN(time)
         ? [{ table, at: time }]
         : [];
   });
}

/**
 * Whether the table an entry's boundary describes was rebuilt in full since
 * the entry's build, by a run of `runs` (any status, `excludeId` aside) that
 * recorded the rebuild ({@link WRITES_KEY}, `rebuilt`): its run swapped a
 * rebuild in, so the table no longer holds what the boundary describes. A
 * rebuild that committed has a newer entry of its own, at its own
 * generation. Compared by generation, never a clock:
 *
 * - a rebuild recorded at the entry's own address is since the entry's build
 *   when it wrote a later generation there;
 * - one recorded at another address (a `name=` table two definitions
 *   write), or one either side of which names no generation, cannot be
 *   ordered by generation: it is taken as since the entry's build while it
 *   is the newest rebuild recorded for the table, runs in the run store's
 *   order. A later rebuild at the entry's own address settles it.
 *
 * A rebuild an earlier release recorded names no address or generation, only
 * when it was recorded; it is read as it was then, against the entry's
 * `builtAt`, so an upgrade reseeds nothing. The copy this release writes
 * beside a `rebuilt` record ({@link withRebuiltRecord}) is not read: a
 * `reseededTables` record of a table the same run records as `rebuilt` is
 * that copy.
 *
 * Tables are compared as {@link tableIdentity} does, so two names that may
 * be one table are taken as one: the safe direction, a seed.
 */
export function rebuiltSince(
   runs: readonly RunRecord[],
   excludeId?: string,
): (entry: {
   physicalTableName: string;
   address: string;
   generation: number | undefined;
   builtAt?: string;
}) => boolean {
   const byTable = new Map<string, WriteRecord[]>();
   const legacy = new Map<string, number>();
   const ordered = [...runs]
      .filter((m) => m.id !== excludeId)
      .sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime());
   for (const m of ordered) {
      const rebuiltHere = new Set<string>();
      for (const r of writeRecordsIn(m.metadata)) {
         if (r.rebuilt !== true) continue;
         const key = tableIdentity(r.physicalTableName);
         rebuiltHere.add(key);
         byTable.set(key, [...(byTable.get(key) ?? []), r]);
      }
      for (const r of legacyReseedsIn(m.metadata)) {
         const key = tableIdentity(r.table);
         if (rebuiltHere.has(key)) continue;
         legacy.set(key, Math.max(legacy.get(key) ?? r.at, r.at));
      }
   }
   return ({ physicalTableName, address, generation, builtAt }) => {
      const key = tableIdentity(physicalTableName);
      const at = legacy.get(key);
      if (at !== undefined) {
         const built = builtAt === undefined ? NaN : Date.parse(builtAt);
         if (Number.isNaN(built) || at > built) return true;
      }
      const records = byTable.get(key) ?? [];
      return records.some((r, i) =>
         r.sourceEntityId === address &&
         r.generation !== undefined &&
         generation !== undefined
            ? r.generation > generation
            : i === records.length - 1,
      );
   };
}

/** A metadata list of table names, or empty. */
export function tableNamesIn(
   metadata: Record<string, unknown> | null,
   key: string,
): string[] {
   const tables = metadata?.[key];
   return Array.isArray(tables)
      ? tables.filter((t): t is string => typeof t === "string")
      : [];
}

/** Whether `reader` serves from what run `m` built. */
export function readsRun(m: RunRecord, reader: ServingReader): boolean {
   // A version's id is not enough: a deleted version of that id may have built
   // the package's shared tables, which its successor does not own.
   if (reader.owned !== undefined) {
      return m.version === reader.owned && isVersionOwnedRun(m);
   }
   if (isVersionOwnedRun(m)) return false;
   // A run with instructions built the tables its caller named for its own
   // version: another version never serves them, nor counts it as the newest.
   return !(
      reader.versionId !== undefined &&
      m.mode === "orchestrated" &&
      m.version !== null &&
      m.version !== reader.versionId
   );
}

/** When a committed run committed; runs are ordered by it, not by creation. */
export function committedAt(
   m: Pick<RunRecord, "completedAt" | "createdAt">,
): number {
   return (m.completedAt ?? m.createdAt).getTime();
}

/**
 * What a package serves from: the entries of the newest committed run among
 * the runs `reader` reads (see readsRun), less the tables a later run has
 * superseded (see SUPERSEDED_TABLES_KEY), and that run's metadata.
 * `excludeId` skips one run, the one asking.
 */
export function newestServingManifest(
   runs: RunRecord[],
   reader: ServingReader,
   excludeId?: string,
): {
   entries: Record<string, ManifestEntry>;
   metadata: RunRecord["metadata"];
} {
   let newest: RunRecord | undefined;
   for (const m of runs) {
      if (m.id === excludeId || !readsRun(m, reader)) continue;
      if (m.status !== "MANIFEST_FILE_READY" || !m.manifest?.entries) continue;
      if (!newest || committedAt(m) > committedAt(newest)) newest = m;
   }
   if (!newest?.manifest?.entries) return { entries: {}, metadata: null };
   const { metadata } = newest;
   const superseded = new Set(
      tableNamesIn(newest.metadata, SUPERSEDED_TABLES_KEY).map(tableIdentity),
   );
   if (superseded.size === 0) {
      return { entries: newest.manifest.entries, metadata };
   }
   const entries = Object.fromEntries(
      Object.entries(newest.manifest.entries).filter(
         ([, entry]) => !superseded.has(tableIdentity(entry.physicalTableName)),
      ),
   );
   return { entries, metadata };
}

/** The entries of {@link newestServingManifest}. */
export const newestServingEntries = (
   ...of: Parameters<typeof newestServingManifest>
): Record<string, ManifestEntry> => newestServingManifest(...of).entries;

/**
 * Each incremental source's newest entry among the committed runs `reader`
 * reads, by content address, whichever run wrote it: a run of some sources
 * commits a manifest naming only those, so an extension it did not build
 * last recorded its boundary, and which build of its parent's table that
 * boundary was reached over, in an older run (incremental_upstream.ts).
 * `excludeId` skips one run, the one asking.
 *
 * An entry is taken only while it is the newest record of its table: never
 * one its run has marked superseded (SUPERSEDED_TABLES_KEY), nor one naming
 * a table a later committed run recorded again (for any source), nor one
 * built before a run of any status rebuilt its table in full
 * ({@link rebuiltSince}), since in each case the table no longer holds what
 * the entry says.
 */
export function newestIncrementalEntries(
   runs: RunRecord[],
   reader: ServingReader,
   excludeId?: string,
): Record<string, ManifestEntry> {
   const committed = runs
      .filter(
         (m) =>
            m.id !== excludeId &&
            readsRun(m, reader) &&
            m.status === "MANIFEST_FILE_READY" &&
            m.manifest?.entries,
      )
      .sort((a, b) => committedAt(b) - committedAt(a));
   const out: Record<string, ManifestEntry> = {};
   // Each table a newer run recorded, by where it lives.
   const newer = new Set<string>();
   // Each table a run of any status rebuilt in full after an entry's build.
   const rebuilt = rebuiltSince(runs, excludeId);
   for (const m of committed) {
      const superseded = new Set(
         tableNamesIn(m.metadata, SUPERSEDED_TABLES_KEY).map(tableIdentity),
      );
      const recorded: string[] = [];
      for (const [address, entry] of Object.entries(m.manifest!.entries!)) {
         const table = recordedTable(entry);
         recorded.push(table);
         if (
            out[address] ||
            !entry.ledger ||
            superseded.has(tableIdentity(entry.physicalTableName)) ||
            newer.has(table) ||
            rebuilt({
               physicalTableName: entry.physicalTableName,
               address: generationAddress(entry) ?? address,
               generation: entryGeneration(entry),
               builtAt: entry.builtAt,
            })
         ) {
            continue;
         }
         out[address] = entry;
      }
      for (const table of recorded) newer.add(table);
   }
   return out;
}

/** Where an entry's table lives, for telling whether two entries name one. */
function recordedTable(entry: ManifestEntry): string {
   return JSON.stringify([
      entry.connectionName ?? null,
      entryDestination(entry) ?? null,
      tableIdentity(entry.physicalTableName),
   ]);
}

/**
 * What a physical table name names, for telling whether two runs write the
 * same table: its last segment, unquoted, without letter case. Two names a
 * warehouse may read as one table (`summary` and `SUMMARY` in DuckDB, or
 * `main.summary` and `summary`) get one identity. It can also give two
 * distinct tables one (`a.t` and `b.t`), which only ever makes a run refuse
 * or a version serve live: the safe direction.
 */
export function tableIdentity(physicalTableName: string): string {
   return leafKey(physicalTableName);
}
