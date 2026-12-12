// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { leafKey } from "../materialization/domain/physical_table";
import { contractWithoutPassedKeys } from "../materialization/domain/column_contract";
import { isActiveRun, entryDestination } from "../materialization/domain/types";
import { createHash } from "crypto";
import type {
   Materialization,
   ResourceRepository,
} from "../../storage/DatabaseInterface";
import {
   isLegacyFailedEntry,
   type ManifestEntry,
} from "../materialization/domain/types";
import { readRunHistory } from "./run_history";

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
   m: Pick<Materialization, "version" | "metadata">,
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
export function readsRun(m: Materialization, reader: ServingReader): boolean {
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
function committedAt(m: Materialization): number {
   return (m.completedAt ?? m.createdAt).getTime();
}

/**
 * The entries a package serves from: those of the newest committed run among
 * the runs `reader` reads (see readsRun), less the tables a later run has
 * superseded (see SUPERSEDED_TABLES_KEY). `excludeId` skips one run, the one
 * asking.
 */
export function newestServingEntries(
   runs: Materialization[],
   reader: ServingReader,
   excludeId?: string,
): Record<string, ManifestEntry> {
   let newest: Materialization | undefined;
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
   runs: Materialization[],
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
         if (isLegacyFailedEntry(entry)) continue;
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

/**
 * How a loaded package finds, in the store, the tables it serves from (see
 * newestServingEntries). While a run of the package is still active it may
 * be rewriting a table in place, so no key check a contract records as
 * passed is bound then: those tables' joins that need a verdict answer live
 * until a bind after the run ends (the run's own load binds what it found).
 * A check that found its key repeated stays bound: it only ever declines.
 */
export function runStoreBindingResolverFor(
   repository: Pick<
      ResourceRepository,
      "listMaterializations" | "listRunHistory"
   >,
   environmentId: string,
): (
   packageName: string,
   reader: ServingReader,
) => Promise<Record<string, ManifestEntry>> {
   return async (packageName, reader) => {
      const runs = await readRunHistory(
         repository,
         environmentId,
         packageName,
         reader.owned !== undefined ? { version: reader.owned } : undefined,
      );
      const entries = storedServingEntries(runs, reader);
      return runs.some((run) => isActiveRun(run.status))
         ? withoutPassedKeyChecks(entries)
         : entries;
   };
}

/** `entries`, each with no passed key check in its contract ({@link contractWithoutPassedKeys}). */
function withoutPassedKeyChecks(
   entries: Record<string, ManifestEntry>,
): Record<string, ManifestEntry> {
   return Object.fromEntries(
      Object.entries(entries).map(([id, entry]) => [
         id,
         entry.contract === undefined
            ? entry
            : {
                 ...entry,
                 contract: contractWithoutPassedKeys(
                    entry.contract,
                 ) as ManifestEntry["contract"],
              },
      ]),
   );
}

/**
 * The entries `reader` serves from the store: {@link newestServingEntries},
 * less any that records a failed source. Legacy tolerance, removable with
 * `ManifestEntry.error`: manifests from 0.0.245-0.0.246 record failed sources
 * among their entries, naming a table that was never created. Every read of
 * the store for serving or reuse goes through this one.
 */
export function storedServingEntries(
   runs: Materialization[],
   reader: ServingReader,
   excludeId?: string,
): Record<string, ManifestEntry> {
   return Object.fromEntries(
      Object.entries(newestServingEntries(runs, reader, excludeId)).filter(
         ([, entry]) => !isLegacyFailedEntry(entry),
      ),
   );
}

/*
 * The names auto-run gave the tables it named before readable names
 * (domain/table_name.ts). Kept only to re-derive them exactly, so a run can
 * tell a table this package built under its old name from anything else, and
 * reclaim it once its readable replacement has committed
 * (Reclaimer.reclaimRenamedTables).
 */

/**
 * The longest table segment a version-owned name may have: Postgres truncates
 * identifiers at 63 characters, and a build appends a 13-character staging
 * suffix to the name while it builds.
 */
const VERSIONED_TABLE_SEGMENT_MAX = 50;

/** Whose a `scope: version` table is: one version of one package. */
export interface VersionTableOwner {
   environmentName: string;
   packageName: string;
   version: string;
}

/**
 * The suffix that makes a self-assigned table one version's own, under
 * `scope: version`: `__v1_2_3_<8 hex>`. The digits are the version's release,
 * so a name says which version built it. The hex is a hash of the
 * environment, the package and the whole version:
 *
 *  - the package and environment, because tables live on connections that
 *    packages, and environments, can share: two packages at the same version
 *    with the same `persist name=` would otherwise build one table, and
 *    archiving one version would drop the table the other still serves;
 *  - the whole version, because a pre-release's or build's dots, dashes and
 *    plus signs cannot stand in an identifier, and the underscored form alone
 *    could name two versions (`1.0.0-rc.1` and `1.0.0-rc-1`).
 */
export function versionTableSuffix(owner: VersionTableOwner): string {
   const release = /^(\d+)\.(\d+)\.(\d+)/.exec(owner.version);
   const base = release
      ? `${release[1]}_${release[2]}_${release[3]}`
      : owner.version.replace(/[^A-Za-z0-9]/g, "_");
   const owned = JSON.stringify([
      owner.environmentName,
      owner.packageName,
      owner.version,
   ]);
   return `__v${base}_${shortHash(owned)}`;
}

/** Whose an auto-run's shared tables are: one package of one environment. */
export interface PackageTableOwner {
   environmentName: string;
   packageName: string;
}

/**
 * The suffix that makes an auto-run's self-assigned table name this package's
 * own, for an unversioned package or the shared tables of a `scope: package`
 * one: `__p<8 hex>`, a hash of the environment and the package.
 *
 * Tables live on connections and storage destinations that packages, and
 * environments, can share. Named after the source alone, two packages that
 * each persist a source called `orders` on one schema would build one table,
 * each overwriting the other's rows and serving whichever wrote last. An
 * explicit `name=` is not suffixed (the author chose it, and an outside reader
 * may rely on it); its table is checked for ownership before every build
 * instead (table_ownership.ts). A `scope: version` table takes
 * {@link versionTableSuffix}, which hashes the environment and package too.
 *
 * The hash keeps tables apart within one server. Two servers whose
 * environments and packages have the same names must not share a schema.
 */
export function packageTableSuffix(owner: PackageTableOwner): string {
   return `__p${shortHash(
      JSON.stringify(["package", owner.environmentName, owner.packageName]),
   )}`;
}

/**
 * A self-assigned name made one version's own: `base` with `suffix` on its
 * table segment (the part after the last dot), kept within
 * VERSIONED_TABLE_SEGMENT_MAX so a dialect that truncates long identifiers
 * never folds two versions' tables into one. A segment too long for the
 * suffix is cut and given 8 hex of its hash, so distinct names stay distinct.
 */
export function versionedTableName(base: string, suffix: string): string {
   const dot = base.lastIndexOf(".");
   const prefix = base.slice(0, dot + 1);
   const segment = base.slice(dot + 1);
   if (segment.length + suffix.length <= VERSIONED_TABLE_SEGMENT_MAX) {
      return `${prefix}${segment}${suffix}`;
   }
   const digest = shortHash(segment);
   const room = VERSIONED_TABLE_SEGMENT_MAX - suffix.length - digest.length - 1;
   return `${prefix}${segment.slice(0, Math.max(room, 1))}_${digest}${suffix}`;
}

function shortHash(text: string): string {
   return createHash("sha256").update(text).digest("hex").substring(0, 8);
}
