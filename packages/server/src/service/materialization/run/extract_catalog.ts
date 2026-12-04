// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract build's commit protocol on its DuckLake destination
 * (docs/extracts.md, "Building a generation"): where a build writes
 * ({@link Site}), the address's head table it claims in its transaction,
 * the write-once check, the tag its commit carries with this build's nonce,
 * and how a commit is confirmed afterwards: by the snapshot tagged as its
 * generation that changed its table, read from the catalog's metadata.
 */

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { randomUUID } from "node:crypto";
import type { components } from "../../../api";
import { logger } from "../../../logger";
import { quoteManifestTablePath } from "../../quoting";
import { STORAGE_DIALECT } from "../domain/dialect";
import {
   generationTable,
   type ExtractBuildOrder,
} from "../domain/extract_generation";
import {
   claimHeadSql,
   headTableName,
   headTableSql,
   snapshotIdsOf,
   snapshotsChangingSql,
   tagCommitSql,
   taggedSnapshots,
   type TaggedSnapshot,
} from "../domain/extract_snapshots";
import {
   destinationSchemaOf,
   storageTablePath,
} from "../domain/storage_table_path";
import { resultRows } from "./build_read_cost";
import type { BuildEnvironment } from "./build_upstreams";
import { liveTableId } from "./ducklake_metadata";
import {
   ExtractBuildConflictError,
   ExtractBuildRefusedError,
   ExtractUnconfirmedError,
} from "./extract_build_errors";
import { withDestinationSession } from "./materialization_build_session";
import { sqlString } from "./warehouse_sql";

type ApiConnection = components["schemas"]["Connection"];

/** The destination's connection and the names a build writes there. */
export interface Site {
   destinationName: string;
   destinationConnection: ApiConnection;
   environmentPath: string;
   schema: string;
}

/** Destination `name` of `environment`, as a build writes to it. */
export function siteOf(
   name: string,
   environment: Pick<
      BuildEnvironment,
      "getStorageDestination" | "getEnvironmentPath"
   >,
): Site {
   const destinationConnection = environment.getStorageDestination(name);
   return {
      destinationName: name,
      destinationConnection,
      environmentPath: environment.getEnvironmentPath(),
      schema: destinationSchemaOf(destinationConnection),
   };
}

/** `table` in `schema` of the catalog attached as `alias`, quoted. */
export const quoted = (alias: string, schema: string, table: string) =>
   quoteManifestTablePath(
      storageTablePath(alias, table, schema),
      STORAGE_DIALECT,
   );

/** `sql`'s rows on `session`, uncapped. */
export const rowsOf = async (
   session: DuckDBConnection,
   sql: string,
): Promise<Record<string, unknown>[]> =>
   resultRows(await session.runSQL(sql, { rowLimit: 1_000_000 }));

/** `value` as a DuckDB string literal. */
export const sqlText = (value: string) => sqlString(value, STORAGE_DIALECT);

/** A build's nonce, which its commit message names (domain/extract_snapshots.ts, `tagCommitSql`). */
export function buildNonce(): string {
   return randomUUID();
}

/**
 * Each snapshot of `site`'s catalog that changed `table`, oldest first;
 * undefined when the catalog holds no such live table. The table is found
 * in the destination schema through the catalog's metadata, in its
 * configured `metadataSchema`; metadata that cannot be read throws.
 */
async function snapshotsChanging(
   session: DuckDBConnection,
   site: Site,
   table: string,
): Promise<number[] | undefined> {
   const run = (sql: string) => rowsOf(session, sql);
   const id = await liveTableId(
      run,
      site.destinationName,
      site.destinationConnection.ducklakeConnection?.catalog?.metadataSchema ||
         undefined,
      site.schema,
      table,
      STORAGE_DIALECT,
   );
   if (id === undefined) return undefined;
   const [row] = await run(
      snapshotsChangingSql(site.destinationName, id, site.schema, table),
   );
   return snapshotIdsOf(row);
}

/**
 * The newest snapshot that changed `table`: its head, which an incremental
 * build checks is the snapshot it extends. A snapshot that touched the
 * table without changing its rows (a compaction) is a head too, which fails
 * safe: the build fails and the host reseeds.
 */
export async function tableHead(
   session: DuckDBConnection,
   site: Site,
   table: string,
): Promise<number | undefined> {
   const changes = await snapshotsChanging(session, site, table);
   return changes?.[changes.length - 1];
}

/** The snapshots tagged as `generation` of `address`, and which of them changed `table`. */
async function generationCommits(
   session: DuckDBConnection,
   site: Site,
   address: string,
   generation: number,
   table: string,
): Promise<{ tagged: TaggedSnapshot[]; changing: ReadonlySet<number> }> {
   const tagged = (
      await taggedSnapshots(
         (sql) => rowsOf(session, sql),
         site.destinationName,
         [address],
      )
   ).filter((t) => t.generation === generation);
   const changing = new Set(
      tagged.length === 0
         ? []
         : ((await snapshotsChanging(session, site, table)) ?? []),
   );
   return { tagged, changing };
}

/** Refuse `generation` when it is already written: generations are write-once. */
function refuseWritten(written: boolean, generation: number): void {
   if (written) {
      throw new ExtractBuildRefusedError(
         `generation ${generation} is already written (generations are write-once): build the next one`,
      );
   }
}

const tags = (tagged: readonly TaggedSnapshot[], generation: number) =>
   tagged.some((t) => t.generation === generation);

/** Refuse a generation already recorded, as a table or as a tagged snapshot. */
export async function refuseWrittenGeneration(
   order: ExtractBuildOrder,
   site: Site,
   signal: AbortSignal | undefined,
): Promise<void> {
   const { address } = order.planned;
   await withDestinationSession(
      site,
      { purpose: "extract_check", readOnly: true, signal },
      async (session) => {
         const tables = await rowsOf(
            session,
            `SELECT lower(table_name) AS t FROM duckdb_tables() WHERE lower(database_name) = lower(${sqlText(site.destinationName)}) AND lower(schema_name) = lower(${sqlText(site.schema)}) AND lower(table_name) = ${sqlText(generationTable(address, order.generation))}`,
         );
         const tagged = await taggedSnapshots(
            (sql) => rowsOf(session, sql),
            site.destinationName,
            [address],
         );
         refuseWritten(
            tables.length > 0 || tags(tagged, order.generation),
            order.generation,
         );
      },
   );
}

/**
 * Make sure the address's head table exists with its one row, in its own
 * commit: every build of the address rewrites that row in its transaction.
 * Two first builds that both make it conflict, and the one that lost finds
 * it made.
 */
export async function ensureAddressHead(
   order: ExtractBuildOrder,
   site: Site,
   signal: AbortSignal | undefined,
): Promise<void> {
   const head = quoted(
      site.destinationName,
      site.schema,
      headTableName(order.planned.address),
   );
   await withDestinationSession(
      site,
      { purpose: "extract_heads", build: true, signal },
      async (session) => {
         try {
            await session.runSQL(headTableSql(head));
         } catch (error) {
            const made = await rowsOf(
               session,
               `SELECT count(*) AS n FROM ${head}`,
            ).catch(() => []);
            if (Number(made[0]?.n ?? 0) === 0) throw error;
         }
      },
   );
}

/**
 * In a build's transaction, before it commits: refuse a generation already
 * written, rewrite the address's head table, so a concurrent build of the
 * address cannot also commit, and tag the commit with the generation it
 * writes and this build's `nonce`. Write-once is decided inside the commit,
 * not only before it.
 */
export async function claimGeneration(
   session: DuckDBConnection,
   site: Site,
   address: string,
   generation: number,
   nonce: string,
): Promise<void> {
   const tagged = await taggedSnapshots(
      (sql) => rowsOf(session, sql),
      site.destinationName,
      [address],
   );
   refuseWritten(tags(tagged, generation), generation);
   await session.runSQL(
      claimHeadSql(
         quoted(site.destinationName, site.schema, headTableName(address)),
         generation,
      ),
   );
   await session.runSQL(
      tagCommitSql(site.destinationName, address, generation, nonce),
   );
}

/**
 * The snapshot `order`'s commit made on its table: the one tagged as its
 * generation that changed the table. Anything else, a read that fails
 * included, is {@link ExtractUnconfirmedError}: the commit may have landed.
 */
export async function confirmedSnapshot(
   session: DuckDBConnection,
   site: Site,
   order: ExtractBuildOrder,
): Promise<number> {
   const { address } = order.planned;
   const found = await generationCommits(
      session,
      site,
      address,
      order.generation,
      order.table,
   )
      .then(({ tagged, changing }) =>
         tagged.map((t) => t.snapshot).filter((s) => changing.has(s)),
      )
      .catch(() => []);
   if (found.length !== 1) {
      throw new ExtractUnconfirmedError(address, order.generation);
   }
   return found[0];
}

/** How long the lost-reply probe may take: its own bound, never the run's cancel. */
const LANDED_PROBE_TIMEOUT_MS = 30_000;

/**
 * Whether `order`'s generation landed though its COMMIT's reply was lost:
 * a snapshot tagged as its generation, with this build's `nonce`, changed
 * its table. One tagged with another build's nonce is that build's: this
 * build lost the race ({@link ExtractBuildConflictError}). Its own tag on a
 * snapshot that did not change its table, or a probe that cannot answer, is
 * {@link ExtractUnconfirmedError}. False when no tag is there: nothing
 * committed, and the error stands. It runs on its own bound, never the
 * run's cancel signal: a cancel must not burn a generation that landed.
 */
export async function landedWithoutReply(
   order: ExtractBuildOrder,
   site: Site,
   nonce: string,
): Promise<boolean> {
   const { address } = order.planned;
   let verdict: "own" | "other" | "unconfirmed" | "none";
   try {
      verdict = await withDestinationSession(
         site,
         {
            purpose: "extract_check",
            readOnly: true,
            signal: AbortSignal.timeout(LANDED_PROBE_TIMEOUT_MS),
         },
         async (session) => {
            const { tagged, changing } = await generationCommits(
               session,
               site,
               address,
               order.generation,
               order.table,
            );
            if (tagged.length === 0) return "none" as const;
            const own = tagged.filter((t) => t.nonce === nonce);
            if (own.some((t) => changing.has(t.snapshot)))
               return "own" as const;
            return own.length > 0
               ? ("unconfirmed" as const)
               : ("other" as const);
         },
      );
   } catch {
      verdict = "unconfirmed";
   }
   if (verdict === "unconfirmed") {
      throw new ExtractUnconfirmedError(address, order.generation);
   }
   if (verdict === "other") {
      throw new ExtractBuildConflictError(
         `generation ${order.generation} of ${address} was committed by another build`,
      );
   }
   return verdict === "own";
}

/** Log a failure after a generation's commit, which the generation outlives. */
export function afterCommitFailed(
   order: ExtractBuildOrder,
   error: unknown,
): void {
   logger.warn("An extract generation committed, but a step after it failed", {
      target: order.planned.target,
      address: order.planned.address,
      generation: order.generation,
      // The class only: a driver's text can echo SQL or values.
      error: error instanceof Error ? error.name : typeof error,
   });
}
