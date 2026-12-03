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
 * - Expiry names an explicit version list ({@link expirableSnapshots}): a
 *   cut-off (`older_than`) would expire a bound generation's snapshot, or
 *   pin expiry for every table of a shared catalog.
 *
 * Verified on DuckDB 1.5.5 with DuckLake d8a1881e, over a DuckDB-file and a
 * Postgres catalog: `AT (VERSION => n)` reads, `snapshots()` with commit
 * messages, `ducklake_table_changes`, and `ducklake_expire_snapshots(versions
 * => [...])` sparing every snapshot it does not list, files cleaned up after.
 *
 * - Two incremental builds on one base never both commit: DuckLake lets two
 *   transactions append to one table from the same head and commits both,
 *   so each build also writes the table's comment ({@link markTableSql}),
 *   which DuckLake does conflict on, and the second commit fails. The
 *   comment is a concurrency marker, never data: nothing reads it.
 *
 * Pure: {@link taggedSnapshots} and {@link tableHead} read through the
 * runner they are given.
 */

/** The author every build's commit names. */
export const SNAPSHOT_AUTHOR = "malloy-publisher";

/** The tag of a generation's snapshot: its commit's `commit_extra_info`. */
export function snapshotTag(address: string, generation: number): string {
   return JSON.stringify({ publisherExtract: { address, generation } });
}

/** The address and generation a commit's `commit_extra_info` tags, or undefined. */
export function readSnapshotTag(
   extraInfo: unknown,
): { address: string; generation: number } | undefined {
   if (typeof extraInfo !== "string") return undefined;
   let parsed: unknown;
   try {
      parsed = JSON.parse(extraInfo);
   } catch {
      return undefined;
   }
   const tag = (parsed as { publisherExtract?: unknown } | null)
      ?.publisherExtract as { address?: unknown; generation?: unknown } | null;
   if (
      !tag ||
      typeof tag.address !== "string" ||
      typeof tag.generation !== "number" ||
      !Number.isSafeInteger(tag.generation) ||
      tag.generation < 1
   ) {
      return undefined;
   }
   return { address: tag.address, generation: tag.generation };
}

/** A SQL string literal, for DuckDB. */
export const sqlString = (value: string) => `'${value.replace(/'/g, "''")}'`;

/** A double-quoted DuckDB identifier. */
export const sqlIdent = (value: string) => `"${value.replace(/"/g, '""')}"`;

/**
 * The statement that tags the transaction it runs in as generation
 * `generation` of `address`, on catalog `catalog` (an attach alias).
 */
export function tagCommitSql(
   catalog: string,
   address: string,
   generation: number,
): string {
   return `CALL ${sqlIdent(catalog)}.set_commit_message(${sqlString(SNAPSHOT_AUTHOR)}, ${sqlString(`extract ${address}__g${generation}`)}, extra_info => ${sqlString(snapshotTag(address, generation))})`;
}

/** One tagged snapshot of a catalog. */
export interface TaggedSnapshot {
   address: string;
   generation: number;
   snapshot: number;
}

/**
 * The snapshots of catalog `catalog` (an attach alias) a build tagged with
 * one of `addresses`' generations, read through `run`. Ordered by snapshot.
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
   const rows = await run(
      `SELECT snapshot_id, commit_extra_info FROM ducklake_snapshots(${sqlString(catalog)}) ` +
         `WHERE author = ${sqlString(SNAPSHOT_AUTHOR)} ORDER BY snapshot_id`,
   );
   const tagged: TaggedSnapshot[] = [];
   for (const row of rows) {
      const tag = readSnapshotTag(row.commit_extra_info);
      const snapshot = Number(row.snapshot_id);
      if (
         !tag ||
         (wanted && !wanted.has(tag.address)) ||
         !Number.isSafeInteger(snapshot)
      ) {
         continue;
      }
      tagged.push({ ...tag, snapshot });
   }
   return tagged;
}

/**
 * The statement every build of an address runs in its transaction, on the
 * address's marker table ({@link addressMarkerTable}): it writes that
 * table's comment, so of two transactions that build one address
 * (whatever tables they write: two incremental builds on one head, a full
 * and an incremental build of one generation number), DuckLake refuses the
 * second commit. Verified on DuckDB 1.5.5 with DuckLake d8a1881e over a
 * Postgres catalog: two appends alone both commit; two that each write one
 * table's comment commit once. The comment is a marker, never data, and
 * nothing reads it.
 */
export function markTableSql(
   qualifiedTable: string,
   address: string,
   generation: number,
): string {
   return `COMMENT ON TABLE ${qualifiedTable} IS ${sqlString(`publisher extract ${address} generation ${generation}: a concurrency marker, not data`)}`;
}

/**
 * The newest snapshot of catalog `catalog` that changed `schema.table` (it
 * created the table, or inserted into, deleted from or altered it): the
 * table's head, which an incremental build checks is the snapshot it
 * extends. Undefined when the catalog names no such table, or more than
 * one. A snapshot that touched the table without changing its rows (a
 * compaction) is a head too, which fails safe: the build fails and the host
 * reseeds.
 */
export async function tableHead(
   run: (sql: string) => Promise<readonly Record<string, unknown>[]>,
   catalog: string,
   schema: string,
   table: string,
): Promise<number | undefined> {
   const changes = await snapshotsChanging(run, catalog, schema, table);
   return changes === undefined || changes.length === 0
      ? undefined
      : changes[changes.length - 1];
}

/**
 * Each snapshot of catalog `catalog` that changed `schema.table`, oldest
 * first; undefined when the catalog names no such table, or more than one.
 * What tells a build's own commit apart from another tagged the same: the
 * table it changed.
 */
export async function snapshotsChanging(
   run: (sql: string) => Promise<readonly Record<string, unknown>[]>,
   catalog: string,
   schema: string,
   table: string,
): Promise<number[] | undefined> {
   const ids = await run(
      `SELECT table_id FROM ducklake_table_info(${sqlString(catalog)}) WHERE table_name = ${sqlString(table)}`,
   );
   if (ids.length !== 1) return undefined;
   const id = String(ids[0].table_id);
   const rows = await run(
      `SELECT DISTINCT snapshot_id FROM (SELECT snapshot_id, unnest(map_entries(changes)) AS c FROM ducklake_snapshots(${sqlString(catalog)})) ` +
         `WHERE NOT starts_with(c.key, 'schemas_') AND (list_contains(c.value, ${sqlString(id)}) OR list_contains(c.value, ${sqlString(`${schema}.${table}`)})) ORDER BY snapshot_id`,
   );
   return rows
      .map((r) => Number(r.snapshot_id))
      .filter((n) => Number.isSafeInteger(n));
}

/** The per-address object every build of `address` writes in its transaction: `<address>__w`. */
export function addressMarkerTable(address: string): string {
   return `${address}__w`;
}

/**
 * The snapshots expiry may name: every one of `all` but the newest (the
 * catalog's head, which DuckLake keeps), and but each in `keep` (a snapshot a
 * bound manifest or a serving replica names). Never a cut-off: an explicit
 * list, so nothing kept is ever expired, and a snapshot no one names on a
 * shared catalog is not held back by one that is.
 */
export function expirableSnapshots(
   all: readonly number[],
   keep: ReadonlySet<number>,
): number[] {
   if (all.length === 0) return [];
   const head = Math.max(...all);
   return [...new Set(all)]
      .filter((s) => s !== head && !keep.has(s))
      .sort((a, b) => a - b);
}

/** The call that expires exactly `versions` of catalog `catalog`, or undefined when there are none. */
export function expireSnapshotsSql(
   catalog: string,
   versions: readonly number[],
): string | undefined {
   if (versions.length === 0) return undefined;
   for (const v of versions) {
      if (!Number.isSafeInteger(v) || v < 0) {
         throw new Error(`not a snapshot id: ${String(v)}`);
      }
   }
   return `CALL ducklake_expire_snapshots(${sqlString(catalog)}, versions => [${versions.join(", ")}])`;
}
