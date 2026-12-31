// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An incremental generation's commit (docs/extracts.md, "Incremental
 * extracts"): one transaction on the base's table that checks the table's
 * head is the snapshot it extends, derives the high-water mark from the
 * data at that snapshot (less `lookback=`), reads the origin's rows from
 * it, NULL and non-finite watermarks included, replaces what they replace
 * (by `merge_key=`, else the range), and claims and tags its generation.
 * Its read runs through the origin's newest value, a future-stamped row
 * included; the mark it records is capped (domain/watermark.ts, `markCap`),
 * so such a row is read again by each delta until the cap passes it.
 */

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { quoteIdentifier } from "../../core/quoting";
import { STORAGE_DIALECT } from "../domain/dialect";
import { duckdbString } from "../domain/duckdb_sql";
import type {
   ExtractBuildOrder,
   StoredTableFacts,
} from "../domain/extract_generation";
import {
   capText,
   deltaPredicate,
   finiteMaxSql,
   markSql,
   type DeltaBound,
} from "../domain/watermark";
import { fromSubselect, subselectFor } from "../subselect";
import {
   claimGeneration,
   type GenerationWriter,
   confirmedApart,
   isHere,
   settleCommit,
   quoted,
   boundaryOf,
   buildWatermark,
   recordedBoundary,
   snapshotTime,
   type BuildWatermark,
   rowsOf,
   tableHead,
   type Site,
} from "./extract_catalog";
import {
   ExtractBuildRefusedError,
   ExtractReseedError,
} from "./extract_build_errors";
import {
   addedColumns,
   refuseOnFindings,
   type ExtractOriginRead,
} from "./extract_origin_read";
import { commitNonce, readSnapshotTag } from "../domain/extract_snapshots";
import {
   isMergeKeyGuardFailure,
   isMergeKeyNullFailure,
   replaceStatements,
} from "./incremental_apply";
import {
   inTransaction,
   type IsolatedSessionConnection,
} from "./materialization_build_session";
import { ownedTableMarkStatement } from "./table_ownership";
import {
   bytewiseWatermarkSql,
   extractDeltaSql,
   nonFiniteWatermarkSql,
   watermarkLiteralSql,
} from "./warehouse_sql";

/** What a build wrote: its snapshot, the high-water mark it reached, its columns and rows. */
export interface GenerationWritten {
   snapshot: number;
   watermark?: string;
   schema: { name: string; type: string }[];
   rowCount: number | null;
   /** Warehouse bytes the origin read scanned, when the warehouse reported them. */
   readBytes?: number;
   /** The table's files and bytes after the build; absent when unread. */
   storedTable?: StoredTableFacts;
}

/**
 * How a delta's bound reads a watermark `column` (quoted) of watermark type
 * `type` in `dialect`: its non-finite values in every delta, a string
 * compared bytewise (refused at load where it cannot be).
 */
function boundOf(type: string, column: string, dialect: string): DeltaBound {
   const nonFinite = nonFiniteWatermarkSql(type, column, dialect);
   const compared =
      type === "string" ? bytewiseWatermarkSql(column, dialect) : undefined;
   if (type === "string" && compared === undefined) {
      throw new ExtractBuildRefusedError(
         `a string watermark cannot be compared bytewise on dialect '${dialect}'`,
      );
   }
   return {
      ...(nonFinite ? { nonFinite } : {}),
      ...(compared && compared !== column ? { compared } : {}),
   };
}

/**
 * The high-water mark a delta of `target` from `baseSnapshot` starts at,
 * less `lookback`: the boundary the base generation recorded; else, for a
 * generation an earlier release built, the copy's newest finite value at
 * the base snapshot at or below the cap on the time that snapshot was
 * committed, so a row it copied stamped in the future never becomes the
 * mark, however late this build runs. Never the watermark an entry echoes. Undefined when
 * there is none (every watermark NULL): the delta is then every origin row.
 */
export async function previousMark(
   session: DuckDBConnection,
   site: Site,
   target: string,
   w: BuildWatermark,
   baseSnapshot: number,
   lookback: { seconds?: number; number?: string },
): Promise<string | undefined> {
   const recorded = await recordedBoundary(session, site, baseSnapshot);
   if (recorded === null) return undefined;
   let sql: string;
   if (recorded !== undefined) {
      sql = markSql(
         watermarkLiteralSql(w.kind, recorded, STORAGE_DIALECT),
         w.kind,
         lookback,
      );
   } else {
      const committed = await snapshotTime(session, site, baseSnapshot);
      const cap = committed && capText(w.kind, committed);
      sql = markSql(
         finiteMaxSql(
            w.column,
            w.kind,
            cap === undefined
               ? undefined
               : watermarkLiteralSql(w.kind, cap, STORAGE_DIALECT),
         ),
         w.kind,
         lookback,
         `FROM ${target} AT (VERSION => ${baseSnapshot})`,
      );
   }
   const [mark] = await rowsOf(session, sql);
   return mark?.mark === null || mark?.mark === undefined
      ? undefined
      : String(mark.mark);
}

/**
 * The snapshot an incremental build extends: the base entry's, which must
 * exist, be its table's head, and be the bound build where it was built: a
 * delta elsewhere would leave one table's files in two places, and its commit
 * would name the new one for all of them. One it cannot extend is
 * {@link ExtractReseedError}.
 *
 * A base whose commit does not say where its files are, as every one an earlier
 * release built, is extended unless its binding says it is elsewhere
 * (`Site.places`), and the delta's commit then names the place of this build
 * for the whole table. That is wrong where the destination moved
 * between the two builds. It is accepted, so that no table needs a full build
 * for it and every later move is seen.
 */
async function baseSnapshotOf(
   session: DuckDBConnection,
   site: Site,
   order: ExtractBuildOrder,
): Promise<number> {
   const base = order.baseEntry!;
   const baseSnapshot = base.snapshot;
   const exists = await rowsOf(
      session,
      `SELECT commit_extra_info, commit_message FROM ducklake_snapshots(${duckdbString(site.destinationName)}) WHERE snapshot_id = ${baseSnapshot}`,
   );
   if (exists.length === 0) {
      throw new ExtractReseedError(
         `base generation ${base.generation}'s snapshot ${baseSnapshot} does not exist on ${order.table}: reseed with a full generation`,
         "base_snapshot_missing",
      );
   }
   const tag = readSnapshotTag(exists[0].commit_extra_info);
   const nonce = commitNonce(exists[0].commit_message);
   // A commit with no tag of ours is judged too: it is not the bound build's
   // where that one's id is known.
   const commit = { ...(tag ?? base), ...(nonce && { nonce }) };
   if (!isHere(site, base, commit)) {
      throw new ExtractReseedError(
         `base generation ${base.generation} of ${order.table} is not where storage destination ${site.destinationName} is now, or its catalog there holds another build: reseed with a full generation`,
         "base_moved",
      );
   }
   const head = await tableHead(session, site, order.table);
   if (head !== baseSnapshot) {
      throw new ExtractReseedError(
         `${order.table}'s head is snapshot ${String(head)}, not base generation ${base.generation}'s snapshot ${baseSnapshot}: an incremental generation extends the table's head; reseed with a full generation`,
         "head_mismatch",
      );
   }
   return baseSnapshot;
}

/**
 * The columns of the table at `target`, once the delta staged at `staged`
 * is known to have them, by name and type, `added` (its checks) aside;
 * otherwise throws {@link ExtractReseedError} (`shape_mismatch`): an insert
 * would cast a widened origin column into the table's narrower type (a
 * DECIMAL(10,2) table storing 9.8765 as 9.88), or fill a missing one with
 * NULL.
 */
async function refuseReshapedDelta(
   session: IsolatedSessionConnection,
   staged: string,
   target: string,
   added: readonly string[],
   order: ExtractBuildOrder,
): Promise<string[]> {
   const describe = (relation: string) =>
      rowsOf(session, `DESCRIBE ${relation}`);
   const typesOf = (rows: Record<string, unknown>[]) =>
      new Map(
         rows.map((r) => [
            String(r.column_name).toLowerCase(),
            String(r.column_type),
         ]),
      );
   const skip = new Set(added.map((c) => c.toLowerCase()));
   const delta = typesOf(await describe(staged));
   const described = await describe(target);
   const table = typesOf(described);
   const differs = [...new Set([...delta.keys(), ...table.keys()])]
      .filter((name) => !skip.has(name))
      .filter((name) => delta.get(name) !== table.get(name));
   if (differs.length > 0) {
      const name = differs[0];
      throw new ExtractReseedError(
         `${order.planned.label ?? order.planned.queryName}.${name} reads as ${delta.get(name) ?? "no column"} where ${order.table} holds ${table.get(name) ?? "no column"}: a delta would change its values to fit, so reseed with a full generation`,
         "shape_mismatch",
      );
   }
   return described.map((r) => String(r.column_name));
}

/**
 * The incremental commit, on a session holding the destination attached
 * under its own name. First, outside any transaction, the mark and the
 * delta's read (`sql`, the query as planned, bounded on the watermark, then
 * wrapped by `read`, which `readDelta` turns into a SELECT this session
 * runs: a staged read stages its rows here). Then, in one transaction, the
 * head check and the same mark again, the delta staged, its checks, its
 * columns' types against the table's, its merge keys, its apply, and the
 * claim and tag of its generation with this build's `nonce`. What it
 * committed is confirmed by {@link confirmDelta}, once the session is done.
 */
export async function commitDelta(
   order: ExtractBuildOrder,
   site: Site,
   session: IsolatedSessionConnection,
   sql: string,
   read: ExtractOriginRead,
   readDelta: (deltaSQL: string) => Promise<string>,
   writer: GenerationWriter,
): Promise<CommittedDelta> {
   const { planned } = order;
   const incremental = planned.incremental!;
   const target = quoted(site.destinationName, site.schema, order.table);
   const column = planned.columns.find((c) => c.name === incremental.watermark);
   // The cap on the mark this build records; its read is never capped.
   const w = buildWatermark(order, new Date())!;
   const { kind } = w;
   const chained = planned.upstreams.length > 0;
   // The origin's own type decides its literal (a BigQuery DATETIME's is
   // `DATETIME '…'`); a chained delta reads the copy, which has none.
   const originType = chained ? undefined : column?.originType;
   const dialect = chained ? STORAGE_DIALECT : planned.originDialect;
   const watermark = w.column;
   /** The range from `mark` on, as a literal in `inDialect`. */
   const pastMark = (mark: string, inDialect: string, origin?: string) => ({
      from: watermarkLiteralSql(kind, mark, inDialect, origin),
   });
   const lookback = {
      seconds: incremental.lookbackSeconds,
      number: incremental.lookbackNumber,
   };
   const markAt = (baseSnapshot: number) =>
      previousMark(session, site, target, w, baseSnapshot, lookback);
   // The mark and the delta's read come before the transaction, so a read
   // that stages the origin's rows holds no DuckLake transaction open; the
   // transaction checks the base is still the head, at the same mark.
   const text = await markAt(await baseSnapshotOf(session, site, order));
   const originColumn = quoteIdentifier(incremental.watermark, dialect);
   // Bounded on the query as planned, then read: a read that renders a
   // column as text never meets the bound.
   const select = await readDelta(
      read.wrap(
         extractDeltaSql(
            sql,
            originColumn,
            text === undefined
               ? undefined
               : pastMark(text, dialect, originType),
            boundOf(kind, originColumn, dialect),
            subselectFor(dialect),
         ),
      ),
   );
   let claimed = false;
   await inTransaction(session, target, async () => {
      const baseSnapshot = await baseSnapshotOf(session, site, order);
      if ((await markAt(baseSnapshot)) !== text) {
         throw new ExtractReseedError(
            `${order.table}'s high-water mark at base generation ${order.baseEntry!.generation} moved while its delta was read: reseed with a full generation`,
            "head_mismatch",
         );
      }
      const staged = quoteIdentifier(
         `__extract_delta_${planned.address}_${order.generation}`,
         STORAGE_DIALECT,
      );
      await session.runSQL(
         `CREATE TEMP TABLE ${staged} AS SELECT * ${fromSubselect(select, "__s")}`,
      );
      try {
         await refuseOnFindings(session, staged, read);
         const columns = await refuseReshapedDelta(
            session,
            staged,
            target,
            addedColumns(read),
            order,
         );
         // By merge_key=, its MERGE refusing a NULL or repeated key, else
         // the range it read, NULL watermarks included: a row gone at the
         // origin goes from the copy too.
         const mergeKeys = incremental.mergeKey ? [incremental.mergeKey] : [];
         const replaced =
            text === undefined
               ? undefined
               : deltaPredicate(
                    watermark,
                    pastMark(text, STORAGE_DIALECT),
                    boundOf(kind, watermark, STORAGE_DIALECT),
                 );
         for (const statement of replaceStatements({
            dialect: STORAGE_DIALECT,
            quotedTablePath: target,
            deltaSQL: `SELECT * FROM ${staged}`,
            columns,
            mergeKeys,
            ...(replaced ? { replaced } : {}),
         })) {
            await session.runSQL(statement).catch((error: unknown) => {
               throw mergeKeyRefusal(error, order) ?? error;
            });
         }
      } finally {
         await session.runSQL(`DROP TABLE IF EXISTS ${staged}`).catch(() => {});
      }
      // The commit always changes the generation's table, though its delta
      // be empty: its snapshot is then one that changed that table, which
      // confirmation and binding require. DuckLake lists it as altered even
      // for a mark of the same value.
      await session.runSQL(
         ownedTableMarkStatement(site, order.table, writer.owner),
      );
      await claimGeneration(
         session,
         site,
         planned.address,
         order.generation,
         writer,
         await boundaryOf(session, target, w),
      );
      claimed = true;
   }).catch((error: unknown) =>
      settleCommit(error, order, site, writer.nonce, {
         claimed,
         committed: false,
      }),
   );
   return { target, watermark, kind };
}

/** A delta {@link commitDelta} committed: its table and watermark, as {@link confirmDelta} reads them. */
export interface CommittedDelta {
   target: string;
   watermark: string;
   kind: string;
}

/**
 * The generation `committed` wrote, confirmed apart from the build's
 * session (extract_catalog.ts, `confirmedApart`), with what it reached.
 * Committed: whatever fails from here never reports the generation as a
 * retryable failure.
 */
export function confirmDelta(
   site: Site,
   order: ExtractBuildOrder,
   committed: CommittedDelta,
): Promise<GenerationWritten> {
   return confirmedApart(site, order, (session, snapshot) =>
      reachedAt(
         session,
         committed.target,
         committed.watermark,
         committed.kind,
         snapshot,
      ),
   );
}

/**
 * What a committed delta reached, best-effort: the echoed high-water mark
 * (the mark a next build derives: over finite values only), its row count
 * and its columns. A failure leaves each out; it never fails the
 * committed generation.
 */
async function reachedAt(
   session: DuckDBConnection,
   target: string,
   watermark: string,
   kind: string,
   snapshot: number,
): Promise<Omit<GenerationWritten, "snapshot">> {
   const [reached] = await rowsOf(
      session,
      `SELECT ${finiteMaxSql(watermark, kind)}::VARCHAR AS hwm, count(*) AS n FROM ${target} AT (VERSION => ${snapshot})`,
   ).catch(() => [] as Record<string, unknown>[]);
   const described = await rowsOf(session, `DESCRIBE ${target}`).catch(
      () => [] as Record<string, unknown>[],
   );
   return {
      ...(reached?.hwm !== null && reached?.hwm !== undefined
         ? { watermark: String(reached.hwm) }
         : {}),
      schema: described.flatMap((r) =>
         typeof r.column_name === "string" && typeof r.column_type === "string"
            ? [{ name: r.column_name, type: r.column_type }]
            : [],
      ),
      rowCount: Number.isFinite(Number(reached?.n)) ? Number(reached?.n) : null,
   };
}

/**
 * The refusal of a delta whose merge's guard found a NULL key
 * (`extract-merge-key-null`) or a repeated one
 * (`extract-merge-key-not-unique`): replacing by such a key would drop or
 * double rows. Undefined for any other failure.
 */
function mergeKeyRefusal(
   error: unknown,
   order: ExtractBuildOrder,
): ExtractReseedError | undefined {
   const nullKey = isMergeKeyNullFailure(error);
   if (!nullKey && !isMergeKeyGuardFailure(error)) return undefined;
   const { planned, generation } = order;
   return new ExtractReseedError(
      `${planned.label ?? planned.queryName}'s merge_key="${planned.incremental!.mergeKey}" is ${nullKey ? "null" : "not unique"} in the delta of generation ${generation}: a merge needs a key that is non-null and unique within each delta, so ${generation} was not written`,
      "merge_key_invalid",
      nullKey ? "extract-merge-key-null" : "extract-merge-key-not-unique",
   );
}
