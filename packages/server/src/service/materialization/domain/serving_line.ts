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
   completedAt: Date | null;
   createdAt: Date;
}

/**
 * Who owns the tables a published version's materializations build, decided
 * by the package's `materialization.scope`:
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
export interface ScopedPackage {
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
 * version, for a published version of a `scope: version` package; undefined
 * when it reads the package's shared runs (`scope: package`, or unversioned).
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
   m: Pick<RunRecord, "version" | "metadata">,
): boolean {
   return m.version !== null && m.metadata?.scope === "version";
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
 * Where an auto-run of a `scope: version` version records, before it builds,
 * where each table it writes lives: the table, its source's connection, and
 * its storage destination for a `storage=` table. Its manifest names the
 * tables only once it commits, so this is what lets the version's archive
 * reclaim the tables of a run that failed or was cancelled part-way.
 */
export const WRITES_TARGETS_KEY = "writesTargets";

/** A table a run writes, as {@link WRITES_TARGETS_KEY} records it. */
export interface WriteTarget {
   sourceEntityId: string;
   physicalTableName: string;
   connectionName: string;
   storageDestinationName?: string;
}

/** The {@link WriteTarget}s a run's metadata records, or empty. */
export function writeTargetsIn(
   metadata: Record<string, unknown> | null,
): WriteTarget[] {
   const targets = metadata?.[WRITES_TARGETS_KEY];
   if (!Array.isArray(targets)) return [];
   return targets.filter(
      (t): t is WriteTarget =>
         typeof t === "object" &&
         t !== null &&
         typeof (t as WriteTarget).sourceEntityId === "string" &&
         typeof (t as WriteTarget).physicalTableName === "string" &&
         typeof (t as WriteTarget).connectionName === "string" &&
         ((t as WriteTarget).storageDestinationName === undefined ||
            typeof (t as WriteTarget).storageDestinationName === "string"),
   );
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
   if (reader.owned !== undefined) return m.version === reader.owned;
   if (isVersionOwnedRun(m)) return false;
   // A run with instructions built the tables its caller named for its own
   // version: another version never serves them, nor counts it as the newest.
   return !(
      reader.versionId !== undefined &&
      m.metadata?.mode === "orchestrated" &&
      m.version !== null &&
      m.version !== reader.versionId
   );
}

/** When a committed run committed; runs are ordered by it, not by creation. */
function committedAt(m: RunRecord): number {
   return (m.completedAt ?? m.createdAt).getTime();
}

/**
 * The entries a package serves from: those of the newest committed run among
 * the runs `reader` reads (see readsRun), less the tables a later run has
 * superseded (see SUPERSEDED_TABLES_KEY). `excludeId` skips one run, the one
 * asking.
 */
export function newestServingEntries(
   runs: RunRecord[],
   reader: ServingReader,
   excludeId?: string,
): Record<string, ManifestEntry> {
   let newest: RunRecord | undefined;
   for (const m of runs) {
      if (m.id === excludeId || !readsRun(m, reader)) continue;
      if (m.status !== "MANIFEST_FILE_READY" || !m.manifest?.entries) continue;
      if (!newest || committedAt(m) > committedAt(newest)) newest = m;
   }
   if (!newest?.manifest?.entries) return {};
   const superseded = new Set(
      tableNamesIn(newest.metadata, SUPERSEDED_TABLES_KEY).map(tableIdentity),
   );
   if (superseded.size === 0) return newest.manifest.entries;
   return Object.fromEntries(
      Object.entries(newest.manifest.entries).filter(
         ([, entry]) => !superseded.has(tableIdentity(entry.physicalTableName)),
      ),
   );
}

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
 * a table a later committed run recorded again (for any source), since
 * either way the table no longer holds what the entry says.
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
            newer.has(table)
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
