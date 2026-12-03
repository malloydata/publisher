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
 *   subquery ({@link pinSnapshots}): DuckDB reads `AT (…)` only after a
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
 * The statement every build that commits onto `table` runs in its
 * transaction: it writes the table's comment, so of two transactions that
 * commit onto one table from the same head, DuckLake refuses the second.
 * Verified on DuckDB 1.5.5 with DuckLake d8a1881e over a Postgres catalog:
 * two appends alone both commit; two appends that each write the comment
 * commit once. The comment is a marker, never data, and nothing reads it.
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
   const ids = await run(
      `SELECT table_id FROM ducklake_table_info(${sqlString(catalog)}) WHERE table_name = ${sqlString(table)}`,
   );
   if (ids.length !== 1) return undefined;
   const id = String(ids[0].table_id);
   const rows = await run(
      `SELECT max(snapshot_id) AS head FROM (SELECT snapshot_id, unnest(map_entries(changes)) AS c FROM ducklake_snapshots(${sqlString(catalog)})) ` +
         `WHERE NOT starts_with(c.key, 'schemas_') AND (list_contains(c.value, ${sqlString(id)}) OR list_contains(c.value, ${sqlString(`${schema}.${table}`)}))`,
   );
   const head = rows[0]?.head;
   if (head === null || head === undefined) return undefined;
   const n = Number(head);
   return Number.isSafeInteger(n) ? n : undefined;
}

/**
 * `sql` with each table `pins` names (by its lower-case name, the last part
 * of a qualified path) read at its snapshot: the whole path replaced by
 * `(SELECT * FROM <path> AT (VERSION => <n>))`, so the alias Malloy writes
 * after it stays valid. Only a qualified path is pinned (a bound
 * generation's is always `<catalog>.<schema>.<table>`), never a name inside
 * a string literal or a comment, and never one followed by another `.`
 * (a column of a table of that name).
 */
export function pinSnapshots(
   sql: string,
   pins: ReadonlyMap<string, number>,
): string {
   if (pins.size === 0) return sql;
   let out = "";
   /** Where the dotted path the last identifier belongs to starts in `out`. */
   let pathStart = -1;
   /** Whether the last token emitted (not whitespace) was an identifier, or a `.` after one. */
   let inPath: "ident" | "dot" | undefined;
   const n = sql.length;
   let i = 0;
   const nextNonSpace = (from: number) => {
      let j = from;
      while (j < n && /\s/.test(sql[j])) j++;
      return sql[j];
   };
   const identifier = (text: string, name: string, end: number) => {
      const start = inPath === "dot" ? pathStart : out.length;
      out += text;
      const qualified = inPath === "dot";
      const pin = pins.get(name.toLowerCase());
      if (qualified && pin !== undefined && nextNonSpace(end) !== ".") {
         const path = out.slice(start);
         out = `${out.slice(0, start)}(SELECT * FROM ${path} AT (VERSION => ${pin}))`;
         inPath = undefined;
         pathStart = -1;
         return;
      }
      pathStart = start;
      inPath = "ident";
   };
   while (i < n) {
      const c = sql[i];
      if (c === "'") {
         const escapes =
            i > 0 &&
            (sql[i - 1] === "E" || sql[i - 1] === "e") &&
            (i < 2 || !/[A-Za-z0-9_$]/.test(sql[i - 2]));
         let j = i + 1;
         while (j < n) {
            if (escapes && sql[j] === "\\") {
               j += 2;
               continue;
            }
            if (sql[j] === "'") {
               if (sql[j + 1] === "'") {
                  j += 2;
                  continue;
               }
               break;
            }
            j++;
         }
         out += sql.slice(i, j + 1);
         i = j + 1;
         inPath = undefined;
         continue;
      }
      if (c === "-" && sql[i + 1] === "-") {
         const end = sql.indexOf("\n", i);
         const j = end < 0 ? n : end;
         out += sql.slice(i, j);
         i = j;
         continue;
      }
      if (c === "/" && sql[i + 1] === "*") {
         const end = sql.indexOf("*/", i + 2);
         const j = end < 0 ? n : end + 2;
         out += sql.slice(i, j);
         i = j;
         continue;
      }
      if (c === '"') {
         let j = i + 1;
         let inner = "";
         while (j < n) {
            if (sql[j] === '"') {
               if (sql[j + 1] === '"') {
                  inner += '"';
                  j += 2;
                  continue;
               }
               break;
            }
            inner += sql[j];
            j++;
         }
         identifier(sql.slice(i, j + 1), inner, j + 1);
         i = j + 1;
         continue;
      }
      if (/[A-Za-z_]/.test(c)) {
         let j = i + 1;
         while (j < n && /[A-Za-z0-9_$]/.test(sql[j])) j++;
         identifier(sql.slice(i, j), sql.slice(i, j), j);
         i = j;
         continue;
      }
      if (c === "." && inPath === "ident") {
         out += c;
         inPath = "dot";
         i++;
         continue;
      }
      if (/\s/.test(c)) {
         out += c;
         i++;
         continue;
      }
      out += c;
      inPath = undefined;
      i++;
   }
   return out;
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
