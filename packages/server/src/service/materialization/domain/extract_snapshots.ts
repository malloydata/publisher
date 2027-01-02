// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's generations as DuckLake snapshots: each build commits its
 * generation in one transaction tagged with the generation it wrote, so a
 * generation is the pair (table, snapshot) and is read
 * `AT (VERSION => <snapshot>)` (docs/extracts.md, "Incremental extracts").
 *
 * - The tag ({@link snapshotTag}) is the commit's `commit_extra_info`, set by
 *   `set_commit_message` inside the build's transaction, so the snapshot and
 *   its tag are one commit: a generation's snapshot is found by its tag,
 *   never by "the current snapshot after the commit", which a concurrent
 *   writer on the shared catalog may already have moved.
 * - A read pins a table to a snapshot by replacing its qualified path with a
 *   subquery (the binding's `renameIdentifiers`): DuckDB reads `AT (…)` only after a
 *   table's alias (`t AS a AT (…)`), never before it, and Malloy writes the
 *   alias, so the subquery keeps Malloy's own alias valid wherever it is.
 * - A build's commit is confirmed by the snapshot tagged as its generation
 *   that changed its table ({@link snapshotsChangingEachSql}).
 *
 * SQL builders, and {@link taggedSnapshots}, which reads through the
 * runner it is given: no other I/O. The commit protocol, and
 * `snapshotsChangingTables` (which the build and the binding both confirm a
 * generation by), are run/extract_catalog.ts.
 */

import { commitMessageSql, duckdbString } from "./duckdb_sql";
import { generationTable } from "./extract_generation";
import { isFence } from "./fence";

/** The author every build's commit names. */
export const SNAPSHOT_AUTHOR = "malloy-publisher";

/**
 * The tag of a generation's snapshot: its commit's `commit_extra_info`, and
 * an incremental extract's recorded boundary, where its next delta starts.
 */
export function snapshotTag(
   address: string,
   generation: number,
   boundary?: string | null,
   /** The host's epoch a fenced run wrote it under. */
   fence?: number,
   /** Where the build wrote its files, as a digest (`buildPlaceDigest`). */
   place?: string,
): string {
   return JSON.stringify({
      publisherExtract: {
         address,
         generation,
         ...(boundary !== undefined ? { boundary } : {}),
         ...(fence !== undefined ? { fence } : {}),
         ...(place !== undefined ? { place } : {}),
      },
   });
}

/** What a generation's snapshot is tagged with ({@link snapshotTag}). */
interface SnapshotTag {
   address: string;
   generation: number;
   /**
    * An incremental extract's boundary: the newest watermark its copy holds,
    * no later than its build's clock for a date or timestamp, as a mark's
    * text; null when every watermark is NULL. Absent from a generation an
    * earlier release built.
    */
   boundary?: string | null;
   /**
    * The host's epoch of the fenced run that wrote it; absent from
    * an unfenced run's, and from every generation an earlier release built
    * (which reads past it).
    */
   fence?: number;
   /**
    * Where its build wrote its files: the `buildPlaceDigest` of the
    * destination that build's sessions were opened with. Absent from every
    * generation built before 0.31.0, whose place is then not known.
    */
   place?: string;
}

/** What a build's commit says of it: its tag, and the id in its message. */
export interface CommitTag extends SnapshotTag {
   /** The build's own random id ({@link commitNonce}). */
   nonce?: string;
}

/** The tag of a commit's `commit_extra_info`, or undefined. */
export function readSnapshotTag(extraInfo: unknown): SnapshotTag | undefined {
   if (typeof extraInfo !== "string") return undefined;
   let parsed: unknown;
   try {
      parsed = JSON.parse(extraInfo);
   } catch {
      return undefined;
   }
   const tag = (parsed as { publisherExtract?: unknown } | null)
      ?.publisherExtract as {
      address?: unknown;
      generation?: unknown;
      boundary?: unknown;
      fence?: unknown;
      place?: unknown;
   } | null;
   if (
      !tag ||
      typeof tag.address !== "string" ||
      typeof tag.generation !== "number" ||
      !Number.isSafeInteger(tag.generation) ||
      tag.generation < 1
   ) {
      return undefined;
   }
   return {
      address: tag.address,
      generation: tag.generation,
      ...(typeof tag.boundary === "string" || tag.boundary === null
         ? { boundary: tag.boundary }
         : {}),
      ...(isFence(tag.fence) ? { fence: tag.fence } : {}),
      ...(typeof tag.place === "string" ? { place: tag.place } : {}),
   };
}

/**
 * The statement that tags the transaction it runs in as generation
 * `generation` of `address`, on catalog `catalog` (an attach alias). A
 * build's `nonce` goes in the free-text commit message, which no tag reader
 * parses: what tells a build's own commit from another build's of the same
 * generation (a COMMIT whose reply was lost).
 */
export function tagCommitSql(
   catalog: string,
   address: string,
   generation: number,
   nonce?: string,
   boundary?: string | null,
   fence?: number,
   place?: string,
): string {
   return commitMessageSql(
      catalog,
      SNAPSHOT_AUTHOR,
      `extract ${generationTable(address, generation)}${nonce ? ` build ${nonce}` : ""}`,
      snapshotTag(address, generation, boundary, fence, place),
   );
}

/** The build nonce a tagged commit's message names, or undefined. */
export function commitNonce(message: unknown): string | undefined {
   if (typeof message !== "string") return undefined;
   return / build (\S+)$/.exec(message)?.[1];
}

/** One tagged snapshot of a catalog. */
export interface TaggedSnapshot {
   address: string;
   generation: number;
   snapshot: number;
   /** The build nonce its commit message names, when it names one. */
   nonce?: string;
   /** The host's epoch its tag carries ({@link SnapshotTag.fence}). */
   fence?: number;
   /** Where its build wrote its files ({@link SnapshotTag.place}). */
   place?: string;
}

const unreadable = () =>
   new Error("The catalog's snapshots could not be read.");

/**
 * The items of a `list()` answer: none only from SQL NULL, which it is over
 * no rows. Any other shape throws, since a caller that expires snapshots
 * would read "none" as nothing to protect.
 */
export function listedItems(value: unknown): unknown[] {
   if (value === null) return [];
   if (!Array.isArray(value)) throw unreadable();
   return value;
}

/** A snapshot id a list answers, or a throw. */
export function snapshotIdOf(value: unknown): number {
   const id = /^\d+$/.test(String(value)) ? Number(value) : NaN;
   if (!Number.isSafeInteger(id)) throw unreadable();
   return id;
}

/**
 * The snapshots of catalog `catalog` (an attach alias) a build tagged with
 * one of `addresses`' generations, read through `run`. Ordered by snapshot.
 * Throws when the answer is not a list of snapshots.
 */
export async function taggedSnapshots(
   run: (sql: string) => Promise<readonly Record<string, unknown>[]>,
   catalog: string,
   /** The addresses wanted; undefined for every extract's. */
   addresses: readonly string[] | undefined,
): Promise<TaggedSnapshot[]> {
   if (addresses?.length === 0) return [];
   const wanted = addresses
      ? new Set(addresses.map((a) => a.toLowerCase()))
      : undefined;
   // One row, the snapshots as a list: a runner may cap the rows a
   // statement answers (Malloy's DuckDB connection answers 10 by default).
   const [row] = await run(
      `SELECT list({'s': snapshot_id::VARCHAR, 'i': commit_extra_info, 'm': commit_message} ORDER BY snapshot_id) AS l FROM ducklake_snapshots(${duckdbString(catalog)}) ` +
         `WHERE author = ${duckdbString(SNAPSHOT_AUTHOR)}`,
   );
   const listed = listedItems(row?.l) as ({
      s?: unknown;
      i?: unknown;
      m?: unknown;
   } | null)[];
   const tagged: TaggedSnapshot[] = [];
   for (const item of listed) {
      const snapshot = snapshotIdOf(item?.s);
      const tag = readSnapshotTag(item?.i);
      if (!tag || (wanted && !wanted.has(tag.address))) continue;
      const nonce = commitNonce(item?.m);
      tagged.push({
         address: tag.address,
         generation: tag.generation,
         snapshot,
         ...(nonce ? { nonce } : {}),
         ...(tag.fence !== undefined ? { fence: tag.fence } : {}),
         ...(tag.place !== undefined ? { place: tag.place } : {}),
      });
   }
   return tagged;
}

/**
 * The statement listing, in one row (`m`), each entry of `entries` (each a
 * table's id, or its `schema.table`) that any snapshot of catalog `catalog`
 * changed, as `e` and the snapshots as a list (`l`): each snapshot that created, inserted
 * into, deleted from or altered it, in one scan of the catalog's snapshots.
 * What tells a build's own commit apart from another tagged the same.
 */
export function snapshotsChangingEachSql(
   catalog: string,
   entries: readonly string[],
): string {
   const listed = entries.map(duckdbString).join(", ");
   // One row (a runner may cap the rows): each entry with its snapshots.
   return (
      `SELECT list({'e': e, 'l': l}) AS m FROM (SELECT e, list(DISTINCT snapshot_id::VARCHAR) AS l FROM (SELECT snapshot_id, unnest(c.value) AS e FROM (SELECT snapshot_id, unnest(map_entries(changes)) AS c FROM ducklake_snapshots(${duckdbString(catalog)})) ` +
      `WHERE NOT starts_with(c.key, 'schemas_')) WHERE e IN (${listed}) GROUP BY e)`
   );
}

/**
 * One entry of a `snapshotsChangingEachSql` answer: the table it names, by
 * `tableOf`, and the snapshots that changed it. Throws when it is not one.
 */
export function entryChanges(
   change: unknown,
   tableOf: ReadonlyMap<string, number>,
): { table: number; snapshots: number[] } {
   const { e, l } = (change ?? {}) as { e?: unknown; l?: unknown };
   const table = tableOf.get(String(e));
   // The statement answers only entries it was asked, each with a snapshot: here a null is a misread.
   if (table === undefined || l === null) throw unreadable();
   return { table, snapshots: listedItems(l).map(snapshotIdOf) };
}
