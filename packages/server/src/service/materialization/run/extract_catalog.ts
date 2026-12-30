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

import { newestFence, runFence } from "../domain/fence";
import { FenceStaleError } from "../../../errors";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { AsyncLocalStorage } from "async_hooks";
import type { components } from "../../../api";
import { errorCodeOf } from "../../../error_code";
import { logger } from "../../../logger";
import {
   duckdbIdentifier,
   quoteIdentifier,
   TablePath,
} from "../../core/quoting";
import { STORAGE_DIALECT } from "../domain/dialect";
import { duckdbString } from "../domain/duckdb_sql";
import {
   generationTable,
   namesExtractGeneration,
   type ExtractBuildOrder,
   type StoredTableFacts,
} from "../domain/extract_generation";
import {
   entryChanges,
   listedItems,
   readSnapshotTag,
   snapshotsChangingEachSql,
   tagCommitSql,
   taggedSnapshots,
   type CommitTag,
   type TaggedSnapshot,
} from "../domain/extract_snapshots";
import {
   capText,
   finiteMaxSql,
   markSql,
   watermarkType,
} from "../domain/watermark";
import { watermarkLiteralSql } from "./warehouse_sql";
import {
   destinationSchemaOf,
   storageTablePath,
} from "../domain/storage_table_path";
import { buildPlaceDigest } from "../../address/connection_identity";
import { ExtractPlaces, type NamedBuild } from "../../extracts/extract_places";
import { resultRows } from "./build_read_cost";
import type { BuildEnvironment } from "./build_upstreams";
import {
   liveTableIds,
   liveTables,
   type CatalogRows,
   type LiveTable,
} from "./ducklake_metadata";
import {
   ExtractBuildConflictError,
   ExtractBuildRefusedError,
   ExtractUnconfirmedError,
   isBuildConflict,
} from "./extract_build_errors";
import {
   addedColumns,
   refuseOnFindings,
   type ExtractOriginRead,
} from "./extract_origin_read";
import { withDestinationSession } from "./materialization_build_session";
import { readStoredTableFactsOn } from "./stored_table_facts";
import { ownedTableMarkStatement } from "./table_ownership";

type ApiConnection = components["schemas"]["Connection"];

/** The destination's connection and the names a build writes there. */
export interface Site {
   destinationName: string;
   destinationConnection: ApiConnection;
   environmentPath: string;
   schema: string;
   /** Where the builds the package has bound are; absent where none is kept. */
   places?: ExtractPlaces;
}

/**
 * Whether a build on `site` may extend or copy `build`, whose commit the
 * site's own catalog gives: judged as a query's read of it is.
 */
export const isHere = (site: Site, build: NamedBuild, commit?: CommitTag) =>
   (site.places ?? new ExtractPlaces()).standing(
      build,
      site.destinationConnection,
      commit,
   ) === "here";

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
   TablePath.renderManifest(
      storageTablePath(alias, table, schema),
      STORAGE_DIALECT,
   );

/** `sql`'s rows on `session`, uncapped. */
export const rowsOf = async (
   session: DuckDBConnection,
   sql: string,
): Promise<Record<string, unknown>[]> =>
   resultRows(await session.runSQL(sql, { rowLimit: 1_000_000 }));

/**
 * The per-address conflict object (docs/extracts.md, "Building a
 * generation"): a one-row table `<address>__head` in the destination schema
 * (`generation`). Every build of the address updates that row to the
 * generation it writes, inside its transaction, so of two transactions that
 * build one address (whatever tables they write), DuckLake refuses the
 * second commit. DuckLake conflicts per table, not per row, so each address
 * has its own table: builds of two addresses never refuse each other
 * (tests/integration/extracts pins this on the engine). Its name and shape
 * are the contract's: it shows in the destination's table listing beside
 * the generation tables, and garbage collection never drops it; a caller
 * may, once no generation of the address is left (Reclaimer.dropOrphanHead).
 */
export function headTableName(address: string): string {
   return `${address}__head`;
}

/** The tables of `schema` whose names start with `address`, each with its comment, as `session`'s transaction sees them. */
export const tablesOfAddress = (
   session: DuckDBConnection,
   destinationName: string,
   schema: string,
   address: string,
): Promise<Record<string, unknown>[]> =>
   rowsOf(
      session,
      `SELECT table_name AS name, comment FROM duckdb_tables() WHERE database_name = ${duckdbString(destinationName)} AND lower(schema_name) = lower(${duckdbString(schema)}) AND starts_with(lower(table_name), lower(${duckdbString(address)}))`,
   );

/** The address `table` is named as the head table of, or undefined. */
export function headTableAddress(table: string): string | undefined {
   return /^(.+__x[0-9a-f]{16})__head$/i.exec(table)?.[1];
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
 * The statement a drop of the address's head table runs first: it leaves the
 * row as it is, and conflicts with a build's claim. DuckLake sees no
 * conflict between a claim and the drop alone.
 */
export function touchHeadSql(head: string): string {
   return `UPDATE ${head} SET generation = generation`;
}

/** `schema`.`table` as a snapshot's change may name it: each part bare or double-quoted. */
function qualifiedNames(schema: string, table: string): string[] {
   const forms = (part: string) => [part, duckdbIdentifier(part)];
   return forms(schema).flatMap((s) => forms(table).map((t) => `${s}.${t}`));
}

/**
 * Each snapshot of DuckLake catalog `catalog` (an attach alias, read
 * through `run`) that changed each of `tables` in `schema`, oldest first,
 * by table; a table the catalog holds no live table of is absent. Three
 * statements whatever the number of tables: the catalog's kind, the
 * tables' ids, and one scan of its snapshots. The tables are found through
 * the catalog's metadata, in its configured `metadataSchema`; metadata that
 * cannot be read throws, so a caller fails closed. The extract build and
 * the extract binding both confirm a generation by it.
 */
export async function snapshotsChangingTables(
   run: CatalogRows,
   catalog: string,
   metadataSchema: string | undefined,
   schema: string,
   tables: readonly string[],
): Promise<Map<string, number[]>> {
   const ids = await liveTableIds(
      run,
      catalog,
      metadataSchema,
      schema,
      [...new Set(tables)],
      STORAGE_DIALECT,
   );
   const live = [...ids].map(([table, id]) => ({ schema, table, id }));
   const changed = await snapshotsChangingLive(run, catalog, live);
   return new Map(live.map((t, i) => [t.table, changed[i]]));
}

/**
 * The snapshots that changed each of `tables`, oldest first, in their order:
 * one scan of the catalog's snapshots. Throws when the answer is not one of
 * snapshots.
 */
async function snapshotsChangingLive(
   run: CatalogRows,
   catalog: string,
   tables: readonly LiveTable[],
): Promise<number[][]> {
   if (tables.length === 0) return [];
   // A snapshot names a table it changed by its id, or, created, by its
   // name, each part double-quoted when DuckLake quotes it (a schema such as
   // `my-extracts`). A generation with no rows is named only so: nothing
   // inserted, its id is in no other change.
   const tableOf = new Map<string, number>();
   tables.forEach(({ schema, table, id }, i) => {
      tableOf.set(String(id), i);
      for (const name of qualifiedNames(schema, table)) tableOf.set(name, i);
   });
   const [row] = await run(
      snapshotsChangingEachSql(catalog, [...tableOf.keys()]),
   );
   const out = tables.map((): number[] => []);
   for (const change of listedItems(row?.m)) {
      const { table, snapshots } = entryChanges(change, tableOf);
      for (const id of snapshots) out[table].push(id);
   }
   return out.map((ids) => [...new Set(ids)].sort((a, b) => a - b));
}

/**
 * The snapshots that changed each live extract generation table of catalog
 * `catalog`, every schema's, oldest first. Throws when the metadata cannot
 * be read.
 */
export async function generationTableSnapshots(
   run: CatalogRows,
   catalog: string,
   metadataSchema: string | undefined,
): Promise<number[][]> {
   const live = await liveTables(run, catalog, metadataSchema, STORAGE_DIALECT);
   return snapshotsChangingLive(
      run,
      catalog,
      live.filter((t) => namesExtractGeneration(t.table)),
   );
}

/**
 * {@link snapshotsChangingTables} for `table` in `site`, on `session`:
 * undefined when the catalog holds no such live table.
 */
const siteSnapshotsChanging = async (
   session: DuckDBConnection,
   site: Site,
   table: string,
) =>
   (
      await snapshotsChangingTables(
         (sql) => rowsOf(session, sql),
         site.destinationName,
         site.destinationConnection.ducklakeConnection?.catalog
            ?.metadataSchema || undefined,
         site.schema,
         [table],
      )
   ).get(table);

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
   const changes = await siteSnapshotsChanging(session, site, table);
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
         : ((await siteSnapshotsChanging(session, site, table)) ?? []),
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
            `SELECT lower(table_name) AS t FROM duckdb_tables() WHERE lower(database_name) = lower(${duckdbString(site.destinationName)}) AND lower(schema_name) = lower(${duckdbString(site.schema)}) AND lower(table_name) = ${duckdbString(generationTable(address, order.generation))}`,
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

/** The check a build runs before it claims its generation ({@link withClaimCheck}). */
const claimCheck = new AsyncLocalStorage<() => Promise<void>>();

/**
 * Run `build` with `check` run in its transaction just before it claims its
 * generation ({@link claimGeneration}): a check that throws rolls the
 * transaction back, so the generation's table is never written or tagged.
 */
export function withClaimCheck<T>(
   check: () => Promise<void>,
   build: () => Promise<T>,
): Promise<T> {
   return claimCheck.run(check, build);
}

/**
 * Who writes a generation: the build's `nonce`, tagged on its commit, and the
 * `owner`, marked on its table. Two strings of one kind, so they travel as one
 * object that no call can pass swapped.
 */
export interface GenerationWriter {
   nonce: string;
   owner: string;
}

/**
 * Under a host fence, refuse a claim a newer owner has overtaken:
 * one of the address's commits carries a newer epoch than the run's, or a
 * newer generation than this one (docs/design/stored-generations.md).
 * Inside the claim's transaction, so the epoch read and this commit are one.
 * An unfenced claim checks nothing, as before; over a fenced address it is
 * only logged.
 */
function refuseStaleFence(
   tagged: readonly TaggedSnapshot[],
   address: string,
   generation: number,
   fence: number | undefined,
): void {
   const newest = newestFence(tagged);
   if (fence === undefined) {
      if (newest !== undefined) {
         logger.warn(
            "An unfenced extract build claimed a generation of an address a fenced run wrote",
            { address, generation, newestFence: newest },
         );
      }
      return;
   }
   if (newest !== undefined && newest > fence) {
      throw new FenceStaleError(
         `generation ${generation} of ${address} was not written: fence ${fence} is older than fence ${newest}, which a newer owner wrote it under`,
         fence,
         newest,
      );
   }
   const newestGeneration = Math.max(0, ...tagged.map((t) => t.generation));
   if (newestGeneration > generation) {
      throw new FenceStaleError(
         `generation ${generation} of ${address} was not written: it is not newer than generation ${newestGeneration}, already written`,
         fence,
      );
   }
}

/**
 * In a build's transaction, before it commits: run the build's claim check
 * ({@link withClaimCheck}), refuse a generation already
 * written, rewrite the address's head table (refusing one with no row) and
 * mark it `owner`'s, so a concurrent build of the address cannot also commit,
 * and tag the commit with the generation it writes, this build's `nonce` and
 * where its files are, from the settings its sessions were opened with.
 * Write-once is decided inside the commit, not only before it.
 */
export async function claimGeneration(
   session: DuckDBConnection,
   site: Site,
   address: string,
   generation: number,
   writer: GenerationWriter,
   /** An incremental extract's boundary, recorded in the tag. */
   boundary?: string | null,
): Promise<void> {
   await claimCheck.getStore()?.();
   const tagged = await taggedSnapshots(
      (sql) => rowsOf(session, sql),
      site.destinationName,
      [address],
   );
   refuseWritten(tags(tagged, generation), generation);
   const fence = runFence();
   refuseStaleFence(tagged, address, generation, fence);
   const head = headTableName(address);
   const claimed = await rowsOf(
      session,
      claimHeadSql(quoted(site.destinationName, site.schema, head), generation),
   );
   // A head without its one row was written by hand: refuse rather than build over it.
   if (Number(claimed[0]?.Count) !== 1) {
      throw new ExtractBuildRefusedError(
         `the head table of ${address} does not hold its one row: with no build of it running, drop ${head} with the admin API's table DELETE on an admin-only process (role: admin), which a serving process refuses with SCHEMA_IS_DESTINATION, and the next build recreates it`,
      );
   }
   await session.runSQL(ownedTableMarkStatement(site, head, writer.owner));
   await session.runSQL(
      tagCommitSql(
         site.destinationName,
         address,
         generation,
         writer.nonce,
         boundary,
         fence,
         buildPlaceDigest(site.destinationConnection),
      ),
   );
}

/**
 * The snapshot `order`'s commit made on its table: the one tagged as its
 * generation that changed the table. Anything else, a read that fails
 * included, is {@link ExtractUnconfirmedError}: the commit may have landed.
 */
async function confirmedSnapshot(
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
      .then(({ tagged, changing }) => ({
         tagged: tagged.length,
         confirmed: tagged
            .map((t) => t.snapshot)
            .filter((s) => changing.has(s)),
      }))
      .catch((error: unknown) => ({ error }));
   if (!("confirmed" in found) || found.confirmed.length !== 1) {
      // Why, for whoever reads the log: the commit is never built again.
      logger.warn("An extract generation's commit could not be confirmed", {
         address,
         generation: order.generation,
         ...("error" in found
            ? { code: errorCodeOf(found.error) }
            : { tagged: found.tagged, changedTable: found.confirmed.length }),
      });
      throw new ExtractUnconfirmedError(address, order.generation);
   }
   return found.confirmed[0];
}

/** `order`'s table's row count at `snapshot`, best-effort: null when unread. */
async function rowCountOf(
   session: DuckDBConnection,
   site: Site,
   order: ExtractBuildOrder,
   snapshot: number,
): Promise<{ rowCount: number | null }> {
   const target = quoted(site.destinationName, site.schema, order.table);
   const [counted] = await rowsOf(
      session,
      `SELECT count(*) AS n FROM ${target} AT (VERSION => ${snapshot})`,
   ).catch(() => [] as Record<string, unknown>[]);
   return {
      rowCount: Number.isFinite(Number(counted?.n)) ? Number(counted?.n) : null,
   };
}

/**
 * {@link confirmedWithFacts} for a generation whose commit returned or
 * landed, and `reach(session, snapshot)`, what it reached, read in a session
 * of its own on the landed probe's bound: never the run's cancel signal, nor
 * the build's session, which a lost reply may have closed. A cancel after
 * COMMIT must not burn a generation that landed. A confirmation that fails
 * is {@link ExtractUnconfirmedError}.
 */
export async function confirmedApart<T extends object>(
   site: Site,
   order: ExtractBuildOrder,
   reach: (session: DuckDBConnection, snapshot: number) => Promise<T>,
): Promise<{ snapshot: number; storedTable?: StoredTableFacts } & T> {
   return withDestinationSession(
      site,
      {
         purpose: "extract_check",
         readOnly: true,
         signal: AbortSignal.timeout(LANDED_PROBE_TIMEOUT_MS),
      },
      async (session) => {
         const confirmed = await confirmedWithFacts(session, site, order);
         return { ...confirmed, ...(await reach(session, confirmed.snapshot)) };
      },
   ).catch((error: unknown) => {
      if (error instanceof ExtractUnconfirmedError) throw error;
      // The read failed, not the commit: say why, since the generation is
      // burnt either way.
      logger.warn("An extract generation's commit could not be confirmed", {
         address: order.planned.address,
         generation: order.generation,
         code: errorCodeOf(error),
      });
      throw new ExtractUnconfirmedError(
         order.planned.address,
         order.generation,
      );
   });
}

/**
 * {@link confirmedSnapshot}, and the table's files and bytes after it, read
 * on the same session (stored_table_facts.ts): absent when unread, never a
 * failed build.
 */
async function confirmedWithFacts(
   session: DuckDBConnection,
   site: Site,
   order: ExtractBuildOrder,
): Promise<{ snapshot: number; storedTable?: StoredTableFacts }> {
   const snapshot = await confirmedSnapshot(session, site, order);
   const storedTable = await readStoredTableFactsOn(
      session,
      site.destinationName,
      site.schema,
      order.table,
   );
   return { snapshot, ...(storedTable ? { storedTable } : {}) };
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
async function landedWithoutReply(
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

/** An incremental extract's watermark, as one build reads it. */
export interface BuildWatermark {
   /** The watermark column, quoted for DuckDB. */
   column: string;
   /** Its watermark type (domain/watermark.ts, `watermarkType`). */
   kind: string;
   /**
    * The cap on its recorded mark (domain/watermark.ts, `markCap`), as a
    * mark's text; undefined for a number or string.
    */
   cap?: string;
}

/**
 * `order`'s watermark as a build that starts at `now` reads it, or undefined
 * for an extract that is not incremental; throws when it names no column.
 */
export function buildWatermark(
   order: ExtractBuildOrder,
   now: Date,
): BuildWatermark | undefined {
   const { planned } = order;
   const incremental = planned.incremental;
   if (!incremental) return undefined;
   const column = planned.columns.find((c) => c.name === incremental.watermark);
   if (column === undefined) {
      throw new ExtractBuildRefusedError(
         `its watermark= ${incremental.watermark} is not an output column of ${planned.queryName}`,
      );
   }
   const kind = watermarkType(column.type, column.originType);
   const cap = capText(kind, now);
   return {
      column: quoteIdentifier(incremental.watermark, STORAGE_DIALECT),
      kind,
      ...(cap !== undefined ? { cap } : {}),
   };
}

/**
 * The boundary a generation records (domain/extract_snapshots.ts): the
 * newest finite watermark `target` holds at or below the cap on the build's
 * clock (domain/watermark.ts, `markCap`), read in the build's transaction:
 * always a value the copy holds, so a row it holds stamped in the future
 * never becomes a later delta's mark, and no row stamped between the copy's
 * real newest value and the cap is skipped. Null when there is none.
 */
export async function boundaryOf(
   session: DuckDBConnection,
   target: string,
   w: BuildWatermark,
): Promise<string | null> {
   const atMost =
      w.cap === undefined
         ? undefined
         : watermarkLiteralSql(w.kind, w.cap, STORAGE_DIALECT);
   const [row] = await rowsOf(
      session,
      markSql(
         finiteMaxSql(w.column, w.kind, atMost),
         w.kind,
         {},
         `FROM ${target}`,
      ),
   );
   return row?.mark === null || row?.mark === undefined
      ? null
      : String(row.mark);
}

/**
 * When `snapshot` was committed, as a Date: the clock a generation an
 * earlier release built is capped at, since it recorded no boundary.
 */
export async function snapshotTime(
   session: DuckDBConnection,
   site: Site,
   snapshot: number,
): Promise<Date | undefined> {
   const [row] = await rowsOf(
      session,
      `SELECT strftime(timezone('UTC', snapshot_time), '%Y-%m-%dT%H:%M:%S.%gZ') AS t FROM ducklake_snapshots(${duckdbString(site.destinationName)}) WHERE snapshot_id = ${snapshot}`,
   );
   const millis = Date.parse(String(row?.t));
   return Number.isFinite(millis) ? new Date(millis) : undefined;
}

/**
 * The boundary `snapshot`'s generation recorded in its tag, null when it
 * recorded none (every watermark NULL), or undefined when a generation an
 * earlier release built recorded no boundary at all.
 */
export async function recordedBoundary(
   session: DuckDBConnection,
   site: Site,
   snapshot: number,
): Promise<string | null | undefined> {
   const [row] = await rowsOf(
      session,
      `SELECT commit_extra_info FROM ducklake_snapshots(${duckdbString(site.destinationName)}) WHERE snapshot_id = ${snapshot}`,
   );
   return readSnapshotTag(row?.commit_extra_info)?.boundary;
}

/**
 * The commit step of `order`'s full generation, written once to `target`
 * from `read`: in the transaction, a finding of the read rolls the table
 * back, the read's added columns are dropped, and the generation is
 * claimed, an incremental one with its boundary ({@link boundaryOf}); a failure of the step is settled ({@link settleCommit}).
 */
export function fullGenerationCommit(
   order: ExtractBuildOrder,
   site: Site,
   writer: GenerationWriter,
   read: ExtractOriginRead,
   /** When the generation's read started: its boundary's clock. */
   readStarted: Date = new Date(),
) {
   const target = quoted(site.destinationName, site.schema, order.table);
   const added = addedColumns(read);
   const state = { claimed: false, committed: false };
   const watermark = buildWatermark(order, readStarted);
   return {
      target,
      beforeCommit: async (session: DuckDBConnection) => {
         await refuseOnFindings(session, target, read);
         for (const column of added) {
            await session.runSQL(
               `ALTER TABLE ${target} DROP COLUMN ${quoteIdentifier(column, STORAGE_DIALECT)}`,
            );
         }
         await session.runSQL(
            ownedTableMarkStatement(site, order.table, writer.owner),
         );
         await claimGeneration(
            session,
            site,
            order.planned.address,
            order.generation,
            writer,
            watermark
               ? await boundaryOf(session, target, watermark)
               : undefined,
         );
         state.claimed = true;
      },
      afterCommit: () => {
         state.committed = true;
      },
      settle: (error: unknown) =>
         settleCommit(error, order, site, writer.nonce, state),
      /** The written table's columns, less the read's added ones. */
      columns: (
         schema: readonly { name?: string; type?: string }[],
      ): { name: string; type: string }[] =>
         schema.flatMap((c) =>
            c.name && c.type && !added.includes(c.name)
               ? [{ name: c.name, type: c.type }]
               : [],
         ),
   };
}

/** `order`'s committed generation, confirmed apart, with its row count. */
export function confirmedWithRowCount(site: Site, order: ExtractBuildOrder) {
   return confirmedApart(site, order, (session, snapshot) =>
      rowCountOf(session, site, order, snapshot),
   );
}

/**
 * Settle a build whose commit step failed with `error`. A lost race is
 * rethrown. When this build's own COMMIT returned (`committed`), or it
 * claimed its generation (`claimed`) and the commit landed though its reply
 * was lost, the generation stands: the failure is logged and the build goes
 * on to confirm it, never reported as retryable. Otherwise `error` stands.
 */
export async function settleCommit(
   error: unknown,
   order: ExtractBuildOrder,
   site: Site,
   nonce: string,
   state: { claimed: boolean; committed: boolean },
): Promise<void> {
   if (isBuildConflict(error)) throw error;
   if (
      state.committed ||
      (state.claimed && (await landedWithoutReply(order, site, nonce)))
   ) {
      afterCommitFailed(order, error);
      return;
   }
   throw error;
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
