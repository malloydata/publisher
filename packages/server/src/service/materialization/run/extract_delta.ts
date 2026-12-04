// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An incremental generation's commit (docs/extracts.md, "Incremental
 * extracts"): one transaction on the base's table that checks the table's
 * head is the snapshot it extends, derives the high-water mark from the
 * data at that snapshot (less `lookback=`), reads the origin's rows at or
 * past it, NULL and non-finite watermarks included, replaces what they
 * replace (by `merge_key=`, else the range), and claims and tags its
 * generation.
 */

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { logger } from "../../../logger";
import { quoteIdentifier } from "../../quoting";
import { STORAGE_DIALECT } from "../domain/dialect";
import type { ExtractBuildOrder } from "../domain/extract_generation";
import {
   deltaPredicate,
   markSql,
   watermarkType,
   type DeltaBound,
} from "../domain/extract_watermark";
import { fromSubselect } from "../subselect";
import {
   claimGeneration,
   confirmedSnapshot,
   landedWithoutReply,
   quoted,
   rowsOf,
   sqlText,
   tableHead,
   type Site,
} from "./extract_catalog";
import {
   ExtractBuildRefusedError,
   ExtractReseedError,
} from "./extract_build_errors";
import { isBuildConflict } from "../domain/extract_snapshots";
import {
   refuseOnFindings,
   type ExtractOriginRead,
} from "./extract_origin_read";
import {
   inTransaction,
   type IsolatedSessionConnection,
} from "./materialization_build_session";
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
 * The snapshot an incremental build extends: the base entry's, which must
 * exist and be its table's head. One it cannot extend is
 * {@link ExtractReseedError}.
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
      `SELECT 1 FROM ducklake_snapshots(${sqlText(site.destinationName)}) WHERE snapshot_id = ${baseSnapshot}`,
   );
   if (exists.length === 0) {
      throw new ExtractReseedError(
         `base generation ${base.generation}'s snapshot ${baseSnapshot} does not exist on ${order.table}: reseed with a full generation`,
         "base_snapshot_missing",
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
 * The incremental commit, on a session holding the destination attached
 * under its own name: in one transaction, the head check, the mark, the
 * delta (`read`'s SQL bounded on the watermark, which `readDelta` turns into
 * a SELECT this session runs), its merge keys, its apply, and the claim and
 * tag of its generation with this build's `nonce`.
 */
export async function commitDelta(
   order: ExtractBuildOrder,
   site: Site,
   session: IsolatedSessionConnection,
   read: ExtractOriginRead,
   readDelta: (deltaSQL: string) => Promise<string>,
   nonce: string,
): Promise<GenerationWritten> {
   const { planned } = order;
   const incremental = planned.incremental!;
   const target = quoted(site.destinationName, site.schema, order.table);
   const column = planned.columns.find((c) => c.name === incremental.watermark);
   if (column === undefined) {
      throw new ExtractBuildRefusedError(
         `its watermark= ${incremental.watermark} is not an output column of ${planned.queryName}`,
      );
   }
   const kind = watermarkType(column.type, column.originType);
   const chained = planned.upstreams.length > 0;
   // The origin's own type decides its literal (a BigQuery DATETIME's is
   // `DATETIME '…'`); a chained delta reads the copy, which has none.
   const originType = chained ? undefined : column.originType;
   const dialect = chained ? STORAGE_DIALECT : planned.originDialect;
   const watermark = quoteIdentifier(incremental.watermark, STORAGE_DIALECT);
   let claimed = false;
   await inTransaction(session, target, async () => {
      const baseSnapshot = await baseSnapshotOf(session, site, order);
      // The high-water mark, from the data the base holds, less lookback=;
      // never the watermark an entry echoes. NULL when every stored
      // watermark is: the delta is then every origin row.
      const [mark] = await rowsOf(
         session,
         markSql(target, baseSnapshot, incremental.watermark, kind, {
            seconds: incremental.lookbackSeconds,
            number: incremental.lookbackNumber,
         }),
      );
      const text =
         mark?.mark === null || mark?.mark === undefined
            ? undefined
            : String(mark.mark);
      const originColumn = quoteIdentifier(incremental.watermark, dialect);
      const select = await readDelta(
         extractDeltaSql(
            read.sql,
            originColumn,
            text === undefined
               ? undefined
               : watermarkLiteralSql(kind, text, dialect, originType),
            boundOf(kind, originColumn, dialect),
         ),
      );
      const staged = quoteIdentifier(
         `__extract_delta_${planned.address}_${order.generation}`,
         STORAGE_DIALECT,
      );
      await session.runSQL(
         `CREATE TEMP TABLE ${staged} AS SELECT * ${fromSubselect(select, "__s")}`,
      );
      try {
         await refuseOnFindings(session, staged, read);
         if (incremental.mergeKey !== undefined) {
            const key = quoteIdentifier(incremental.mergeKey, STORAGE_DIALECT);
            await refuseBadMergeKeys(
               session,
               staged,
               key,
               `${planned.label ?? planned.queryName}'s merge_key="${incremental.mergeKey}"`,
               order.generation,
            );
            await session.runSQL(
               `DELETE FROM ${target} WHERE ${key} IN (SELECT ${key} FROM ${staged})`,
            );
         } else if (text === undefined) {
            await session.runSQL(`DELETE FROM ${target}`);
         } else {
            // The range it read is replaced whole, NULL watermarks
            // included: a row gone at the origin goes from the copy too.
            await session.runSQL(
               `DELETE FROM ${target} WHERE ${deltaPredicate(
                  watermark,
                  watermarkLiteralSql(kind, text, STORAGE_DIALECT),
                  boundOf(kind, watermark, STORAGE_DIALECT),
               )}`,
            );
         }
         const without =
            read.checks.length > 0
               ? ` EXCLUDE (${read.checks.map((c) => quoteIdentifier(c, STORAGE_DIALECT)).join(", ")})`
               : "";
         await session.runSQL(
            `INSERT INTO ${target} BY NAME SELECT *${without} FROM ${staged}`,
         );
      } finally {
         await session.runSQL(`DROP TABLE IF EXISTS ${staged}`).catch(() => {});
      }
      // The commit always changes the generation's table, though its delta
      // be empty: its snapshot is then one that changed that table, which
      // confirmation and binding require. Nothing reads the comment.
      await session.runSQL(
         `COMMENT ON TABLE ${target} IS ${sqlText(`extract ${planned.address} g${order.generation}`)}`,
      );
      await claimGeneration(
         session,
         site,
         planned.address,
         order.generation,
         nonce,
      );
      claimed = true;
   }).catch(async (error: unknown) => {
      // A lost race is a conflict; a claimed commit whose reply was lost
      // may have landed, and is then this build's generation.
      if (isBuildConflict(error) || !claimed) throw error;
      if (!(await landedWithoutReply(order, site, nonce))) throw error;
      logger.warn("An extract generation committed with no reply", {
         target: planned.target,
         address: planned.address,
         generation: order.generation,
      });
   });
   // Committed: whatever fails from here never reports the generation as a
   // retryable failure.
   const snapshot = await confirmedSnapshot(session, site, order);
   return {
      snapshot,
      ...(await reachedAt(session, target, watermark, kind, snapshot)),
   };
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
   const finite = nonFiniteWatermarkSql(kind, watermark, STORAGE_DIALECT);
   const [reached] = await rowsOf(
      session,
      `SELECT max(${watermark})${finite ? ` FILTER (WHERE NOT (${finite}))` : ""}::VARCHAR AS hwm, count(*) AS n FROM ${target} AT (VERSION => ${snapshot})`,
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
 * Refuse a delta whose merge keys are NULL or repeated: replacing by such a
 * key would drop or double rows (`extract-merge-key-invalid`).
 */
async function refuseBadMergeKeys(
   session: DuckDBConnection,
   staged: string,
   key: string,
   /** `<q>'s merge_key="<column>"`. */
   named: string,
   generation: number,
): Promise<void> {
   const [row] = await rowsOf(
      session,
      `SELECT count(*) FILTER (WHERE ${key} IS NULL) AS nulls, count(${key}) - count(DISTINCT ${key}) AS repeats FROM ${staged}`,
   );
   const nulls = Number(row?.nulls ?? 0);
   const repeats = Number(row?.repeats ?? 0);
   if (nulls > 0 || repeats > 0) {
      throw new ExtractReseedError(
         `${named} is ${nulls > 0 ? "null" : "not unique"} in the delta of generation ${generation}: a merge needs a key that is non-null and unique within each delta, so ${generation} was not written`,
         "merge_key_invalid",
         "extract-merge-key-invalid",
      );
   }
}
