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
 * - Two builds of one address never both commit: DuckLake lets two
 *   transactions append to one table from the same head and commits both,
 *   so each build also rewrites its address's one-row head table
 *   ({@link headTableName}), which DuckLake does conflict on, and the
 *   second commit fails.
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
const sqlString = (value: string) => `'${value.replace(/'/g, "''")}'`;

/** A double-quoted DuckDB identifier. */
const sqlIdent = (value: string) => `"${value.replace(/"/g, '""')}"`;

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
   const message = `extract ${address}__g${generation}${nonce ? ` build ${nonce}` : ""}`;
   return `CALL ${sqlIdent(catalog)}.set_commit_message(${sqlString(SNAPSHOT_AUTHOR)}, ${sqlString(message)}, extra_info => ${sqlString(snapshotTag(address, generation))})`;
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
      `SELECT list({'s': snapshot_id::VARCHAR, 'i': commit_extra_info, 'm': commit_message} ORDER BY snapshot_id) AS l FROM ducklake_snapshots(${sqlString(catalog)}) ` +
         `WHERE author = ${sqlString(SNAPSHOT_AUTHOR)}`,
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
 * The per-address conflict object (docs/extracts.md, "Building a
 * generation"): a one-row table `<address>__head` in the destination schema
 * (`generation`). Every build of the address updates that row to the
 * generation it writes, inside its transaction, so of two transactions that
 * build one address (whatever tables they write: two incremental builds on
 * one head, a full and an incremental build of one generation number),
 * DuckLake refuses the second commit. DuckLake conflicts per table, not per
 * row, so each address has its own table: builds of two addresses never
 * refuse each other. Verified on DuckDB 1.5.5 with DuckLake d8a1881e over a
 * Postgres catalog: two appends alone both commit; two updates of one table
 * commit once; updates of two tables both commit. A lost race fails
 * `extract-build-conflict` ({@link isBuildConflict}). Its name and shape
 * are the contract's: it shows in the destination's table listing beside
 * the generation tables, and garbage collection never drops it. The head
 * table is not what confirms a commit: every build's commit also changes
 * its generation table (an incremental one with an empty delta through a
 * table comment), and its snapshot is found by that table.
 */
export function headTableName(address: string): string {
   return `${address}__head`;
}

/**
 * The statement that makes the head table `head` (quoted) with its one row,
 * when it is not there: one statement, so two first builds that both make
 * it conflict, and the loser finds it made.
 */
export function headTableSql(head: string): string {
   return `CREATE TABLE IF NOT EXISTS ${head} AS SELECT 0::BIGINT AS generation`;
}

/** The statement a build of `generation` runs on its address's head table, in its transaction. */
export function claimHeadSql(head: string, generation: number): string {
   return `UPDATE ${head} SET generation = ${generation}`;
}

/**
 * Whether `error` (or its text) is DuckLake refusing a commit for a
 * concurrent writer's change to the same table (its `Transaction conflict`):
 * a build that lost a race, which may simply be tried again
 * (`extract-build-conflict`). An origin's own error that mentions a
 * conflict is not one.
 */
export function isBuildConflict(error: unknown): boolean {
   const text = error instanceof Error ? error.message : String(error ?? "");
   return /\bTransaction conflict\b/i.test(text);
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
   /** See {@link snapshotsChanging}. */
   metadataCatalog?: string,
): Promise<number | undefined> {
   const changes = await snapshotsChanging(
      run,
      catalog,
      schema,
      table,
      metadataCatalog,
   );
   return changes === undefined || changes.length === 0
      ? undefined
      : changes[changes.length - 1];
}

/**
 * Each snapshot of catalog `catalog` that changed `schema.table`, oldest
 * first; undefined when the catalog names no such table, or more than one.
 * What tells a build's own commit apart from another tagged the same: the
 * table it changed. The table is found by name in the schema's id, read
 * from the catalog's metadata database (`metadataCatalog`, its quoted
 * reference, dialects/ducklake_catalog.ts `metadataCatalogRef`);
 * where that cannot be read, by name alone, and a name in two schemas
 * finds none.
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
              `SELECT list(schema_id::VARCHAR) AS l FROM ${metadataCatalog}.ducklake_schema WHERE schema_name = ${sqlString(schema)} AND end_snapshot IS NULL`,
           )
              .then(([row]) =>
                 Array.isArray(row?.l)
                    ? (row.l as unknown[]).map(String)
                    : undefined,
              )
              .catch(() => undefined);
   const ids = (
      await run(
         `SELECT table_id, schema_id::VARCHAR AS schema_id FROM ducklake_table_info(${sqlString(catalog)}) WHERE table_name = ${sqlString(table)}`,
      )
   ).filter(
      (r) => schemaIds === undefined || schemaIds.includes(String(r.schema_id)),
   );
   if (ids.length !== 1) return undefined;
   const id = String(ids[0].table_id);
   // One row, the snapshots as a list (a runner may cap the rows).
   const [row] = await run(
      `SELECT list(DISTINCT snapshot_id::VARCHAR) AS l FROM (SELECT snapshot_id, unnest(map_entries(changes)) AS c FROM ducklake_snapshots(${sqlString(catalog)})) ` +
         `WHERE NOT starts_with(c.key, 'schemas_') AND (list_contains(c.value, ${sqlString(id)}) OR list_contains(c.value, ${sqlString(`${schema}.${table}`)}))`,
   );
   return (Array.isArray(row?.l) ? (row.l as unknown[]) : [])
      .map((s) => Number(s))
      .filter((n) => Number.isSafeInteger(n))
      .sort((a, b) => a - b);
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
