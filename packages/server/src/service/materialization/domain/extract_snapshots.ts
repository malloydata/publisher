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
 *   that changed its table ({@link snapshotsChangingSql}).
 *
 * SQL builders, and {@link taggedSnapshots} and `snapshotsChanging` (the
 * extract binding's), which read through the runner they are given: no
 * other I/O. The build's own commit protocol is run/extract_catalog.ts.
 */

import { commitMessageSql, duckdbString } from "./duckdb_sql";

/** The author every build's commit names. */
const SNAPSHOT_AUTHOR = "malloy-publisher";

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
): string {
   return commitMessageSql(
      catalog,
      SNAPSHOT_AUTHOR,
      `extract ${address}__g${generation}${nonce ? ` build ${nonce}` : ""}`,
      snapshotTag(address, generation),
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
   // One row, the snapshots as a list: a runner may cap the rows a
   // statement answers (Malloy's DuckDB connection answers 10 by default).
   const [row] = await run(
      `SELECT list({'s': snapshot_id::VARCHAR, 'i': commit_extra_info, 'm': commit_message} ORDER BY snapshot_id) AS l FROM ducklake_snapshots(${duckdbString(catalog)}) ` +
         `WHERE author = ${duckdbString(SNAPSHOT_AUTHOR)}`,
   );
   const listed = Array.isArray(row?.l)
      ? (row.l as { s?: unknown; i?: unknown; m?: unknown }[])
      : [];
   const tagged: TaggedSnapshot[] = [];
   for (const item of listed) {
      const tag = readSnapshotTag(item?.i);
      const snapshot = Number(item?.s);
      if (
         !tag ||
         (wanted && !wanted.has(tag.address)) ||
         !Number.isSafeInteger(snapshot)
      ) {
         continue;
      }
      const nonce = commitNonce(item?.m);
      tagged.push({ ...tag, snapshot, ...(nonce ? { nonce } : {}) });
   }
   return tagged;
}

/**
 * The statement listing, as one row (`l`), each snapshot of catalog
 * `catalog` that changed table `tableId` (`schema`.`table`): created it, or
 * inserted into, deleted from or altered it. What tells a build's own
 * commit apart from another tagged the same: the table it changed.
 */
export function snapshotsChangingSql(
   catalog: string,
   tableId: number | string,
   schema: string,
   table: string,
): string {
   // One row, the snapshots as a list (a runner may cap the rows).
   return (
      `SELECT list(DISTINCT snapshot_id::VARCHAR) AS l FROM (SELECT snapshot_id, unnest(map_entries(changes)) AS c FROM ducklake_snapshots(${duckdbString(catalog)})) ` +
      `WHERE NOT starts_with(c.key, 'schemas_') AND (list_contains(c.value, ${duckdbString(String(tableId))}) OR list_contains(c.value, ${duckdbString(`${schema}.${table}`)}))`
   );
}

/** The snapshot ids `snapshotsChangingSql`'s row lists, oldest first. */
export function snapshotIdsOf(
   row: Record<string, unknown> | undefined,
): number[] {
   return (Array.isArray(row?.l) ? (row.l as unknown[]) : [])
      .map((s) => Number(s))
      .filter((n) => Number.isSafeInteger(n))
      .sort((a, b) => a - b);
}

/**
 * Each snapshot of catalog `catalog` that changed `schema.table`, oldest
 * first; undefined when the catalog names no such table, or more than one.
 * The table is found by name in the schema's id, read from the catalog's
 * metadata database (`metadataCatalog`, its quoted reference); where that
 * cannot be read, by name alone, and a name in two schemas finds none.
 */
export async function snapshotsChanging(
   run: (sql: string) => Promise<readonly Record<string, unknown>[]>,
   catalog: string,
   schema: string,
   table: string,
   /** The catalog's metadata database, quoted; absent, the table is found by name alone. */
   metadataCatalog?: string,
): Promise<number[] | undefined> {
   const schemaIds =
      metadataCatalog === undefined
         ? undefined
         : await run(
              `SELECT list(schema_id::VARCHAR) AS l FROM ${metadataCatalog}.ducklake_schema WHERE schema_name = ${duckdbString(schema)} AND end_snapshot IS NULL`,
           )
              .then(([row]) =>
                 Array.isArray(row?.l)
                    ? (row.l as unknown[]).map(String)
                    : undefined,
              )
              .catch(() => undefined);
   const ids = (
      await run(
         `SELECT table_id, schema_id::VARCHAR AS schema_id FROM ducklake_table_info(${duckdbString(catalog)}) WHERE table_name = ${duckdbString(table)}`,
      )
   ).filter(
      (r) => schemaIds === undefined || schemaIds.includes(String(r.schema_id)),
   );
   if (ids.length !== 1) return undefined;
   const [row] = await run(
      snapshotsChangingSql(catalog, String(ids[0].table_id), schema, table),
   );
   return snapshotIdsOf(row);
}
