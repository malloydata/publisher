// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's builds (docs/extracts.md, "Building a generation",
 * "Incremental extracts"): each instruction a run checked
 * (`ExtractBuildOrder`) writes one generation into its destination's
 * `destinationSchema`, and reports its manifest entry, or its failure.
 *
 * - **Full** (`<address>__g<N>`): the extract query's rows, written once
 *   (`CREATE TABLE`, never replaced) in one transaction tagged with the
 *   generation (domain/extract_snapshots.ts). An origin that is a
 *   passthrough warehouse (Postgres, BigQuery, Snowflake) is read through
 *   the `storage=` engine's passthrough (`buildSourceIntoStorage`), with its
 *   exact-numeric reads and declared-type casts. A chained extract (its
 *   origin is DuckLake: it reads the package's own extracts) is computed in
 *   the destination's session, from the upstream generations this run wrote
 *   or the host echoed, never from the upstream's bound or current table.
 * - **Incremental**: one transaction on the base's table that checks the
 *   table's head is the snapshot it extends (`extract.base.entry`'s, or for
 *   a full base the snapshot that created the table), derives the
 *   high-water mark from the data (`max(<watermark>)` at that snapshot, less
 *   `lookback=`; an echoed `watermark` is never read), reads the origin's
 *   rows at or past it, replaces what they replace (by `merge_key=`, else
 *   the range), rewrites its address's row of the heads table and tags the commit.
 *   Two such builds on one head never both commit.
 *
 * An origin with no build path yet (DuckDB, MySQL, SQL Server, Trino,
 * Databricks: each its own origin stream) fails its build with a reason,
 * never answered some other way: {@link ORIGIN_BUILDS} is where each joins.
 *
 * Every failure changes nothing that serves: a transaction that does not
 * commit leaves no table and no snapshot, and the previous generation keeps
 * serving.
 *
 * Effects: destination and warehouse SQL through build-scoped sessions.
 */

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { components } from "../../../api";
import { randomUUID } from "node:crypto";
import { classifyBuildError } from "./build_failure_class";
import { logger } from "../../../logger";
import { POSTGRES } from "../../dialects/postgres";
import { fromSubselect } from "../subselect";
import { metadataCatalogRef } from "../../dialects/ducklake_catalog";
import { errMessage } from "../../../utils";
import { boundCatalogReads } from "../../managed_catalog_scope";
import { renameIdentifiers } from "../../extracts/extract_binding";
import { quoteIdentifier, quoteManifestTablePath } from "../../quoting";
import { STORAGE_DIALECT } from "../domain/dialect";
import { PASSTHROUGH_SOURCE_TYPES } from "../domain/source_connection_type";
import {
   autoGeneration,
   autoMode,
   chainedDataAsOf,
   extractManifestEntry,
   extractsInBuildOrder,
   generationTable,
   readEchoedGeneration,
   type ExtractColumn,
   type PlannedExtract,
   type EchoedGeneration,
   type ExtractBuildOrder,
   type ExtractBuildOutcome,
} from "../domain/extract_generation";
import {
   claimHeadSql,
   headTableName,
   headTableSql,
   isBuildConflict,
   snapshotsChanging,
   tableHead,
   tagCommitSql,
   taggedSnapshots,
} from "../domain/extract_snapshots";
import {
   deltaPredicate,
   markSql,
   watermarkType as watermarkTypeOf,
   type DeltaBound,
} from "../domain/extract_watermark";
import {
   bytewiseWatermarkSql,
   extractDeltaSql as deltaSql,
   nonFiniteWatermarkSql,
   watermarkLiteralSql as watermarkLiteral,
} from "./warehouse_sql";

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
import {
   destinationSchemaOf,
   storageTablePath,
} from "../domain/storage_table_path";
import type { ManifestEntry, SourceFailure } from "../domain/types";
import type { BuildEnvironment } from "./build_upstreams";
import {
   buildSourceIntoStorage,
   createTableAndDescribe,
   inTransaction,
   issuePassthroughRead,
   withDestinationSession,
   type BuildSessionDeps,
   type IsolatedSessionConnection,
} from "./materialization_build_session";

type ApiConnection = components["schemas"]["Connection"];

/**
 * The origin types whose rows a build reads today: the passthrough
 * warehouses. Each other origin's stream adds its read path here.
 */
const ORIGIN_BUILDS: ReadonlySet<string> = new Set(PASSTHROUGH_SOURCE_TYPES);

/** A build that failed for a reason a retry will not change. */
export class ExtractBuildRefusedError extends Error {}

type ExtractFinding = components["schemas"]["ExtractFinding"];

/**
 * An incremental build that cannot extend its base: the table's head is not
 * the snapshot it extends, that snapshot is gone or unknown, or the delta's
 * merge keys are NULL or repeated (`code` `extract-merge-key-invalid`). A
 * standalone run builds a full generation instead, in the same run; a
 * host's run fails it, and the host reseeds.
 */
export class ExtractReseedError extends ExtractBuildRefusedError {
   constructor(
      message: string,
      /** Why, as the reseed's log line names it: a constant, never stored values. */
      readonly reason:
         | "head_mismatch"
         | "base_snapshot_missing"
         | "merge_key_invalid",
      readonly code?: string,
   ) {
      super(message);
   }
}

/**
 * A build whose transaction committed but whose snapshot could not be
 * confirmed: its generation may hold rows, so it is never written again,
 * and the host moves on to the next generation.
 */
export class ExtractUnconfirmedError extends ExtractBuildRefusedError {
   readonly code = "extract-generation-unconfirmed";
}

/** The contract's message for a generation committed but not confirmed. */
function unconfirmedMessage(address: string, generation: number): string {
   return `generation ${generation} of ${address} committed, but its snapshot could not be confirmed: build generation ${generation + 1} next, and never build ${generation} again`;
}

/**
 * A build that failed on what its rows hold (`extract-precision-lost`: a
 * value the copy cannot hold exactly), carrying the finding: reported as its
 * `SourceFailure` with the finding's code as `code`, its message as
 * `reason`, the finding as `extractFinding`, and not retryable.
 */
export class ExtractBuildFindingError extends ExtractBuildRefusedError {
   constructor(readonly finding: ExtractFinding) {
      super(finding.message);
   }
}

/**
 * How one origin's rows are read exactly, beyond the passthrough's own
 * conversion (design §7, "The build read path"): the SQL the origin runs,
 * which may add check columns the build reads and drops, and the findings
 * a row of those checks' first values fails the build with. Each origin
 * stream adds its own (the Snowflake stream's sub-microsecond check,
 * `extract-precision-lost`); an origin with none reads the extract's SQL as
 * it is.
 */
export interface ExtractOriginRead {
   /** The SQL the origin runs, the extract's columns and any check column. */
   readonly sql: string;
   /** The check columns `sql` adds: each read, then left out of the copy. */
   readonly checks: readonly string[];
   /** The findings the checks' first values (`min` of each) fail the build with. */
   findings(row: Record<string, unknown>): ExtractFinding[];
}

/** Each origin type's exact read of an extract's SQL, where it has one. */
export type ExtractOriginReads = ReadonlyMap<
   string,
   (planned: PlannedExtract) => ExtractOriginRead
>;

/**
 * Postgres's read: the extract's SQL, plus a check column per numeric
 * output column that is 0 on a row holding NaN in a Postgres `numeric`,
 * which the copy's DECIMAL cannot hold (the passthrough would store it as
 * 0): the build fails `extract-precision-lost` before it commits. A
 * `double precision` NaN is held by the copy's DOUBLE, and passes.
 */
function postgresOriginRead(planned: PlannedExtract): ExtractOriginRead {
   // A number column, and an array of numbers: each may be a numeric.
   const watched = planned.columns.filter(
      (c) =>
         c.type === "number" ||
         (c.type === "array" && c.elementType === "number"),
   );
   if (watched.length === 0) {
      return { sql: planned.sql, checks: [], findings: () => [] };
   }
   // By position: an identifier is cut at 63 bytes, so a check named after
   // its column could be cut, or meet another's.
   const checkOf = (i: number) => `__publisher_nan_${i}`;
   const q = (name: string) => quoteIdentifier(name, POSTGRES.type);
   // Whether a NaN value may not be held: true unless its type is proven a
   // float at bottom (a float4 or float8, a domain over one followed to its
   // base type, or an array of either followed to its element type). A
   // chain not resolved within its depth fails closed. Read only on a row
   // whose value is NaN.
   const notFloatAtBottom = (col: string) =>
      `(WITH RECURSIVE __t(oid, typtype, typbasetype, typelem, typcategory, depth) AS (` +
      `SELECT oid, typtype, typbasetype, typelem, typcategory, 0 FROM pg_catalog.pg_type WHERE oid = pg_typeof(${col}) ` +
      `UNION ALL SELECT p.oid, p.typtype, p.typbasetype, p.typelem, p.typcategory, __t.depth + 1 FROM pg_catalog.pg_type p JOIN __t ` +
      `ON p.oid = CASE WHEN __t.typtype = 'd' THEN __t.typbasetype WHEN __t.typcategory = 'A' THEN __t.typelem END WHERE __t.depth < 8) ` +
      `SELECT NOT coalesce(bool_or(oid IN ('pg_catalog.float4'::regtype, 'pg_catalog.float8'::regtype)), false) FROM __t)`;
   // CASE evaluates in order: the type is read only for a NaN value (a
   // double's NaN equals a numeric's, so the type decides).
   const nanCheck = (c: ExtractColumn) => {
      const col = `__o.${q(c.name)}`;
      const nan =
         c.type === "array"
            ? `'NaN'::numeric = ANY(${col})`
            : `${col} = 'NaN'::numeric`;
      return `CASE WHEN ${nan} THEN CASE WHEN ${notFloatAtBottom(col)} THEN 0 ELSE 1 END ELSE 1 END`;
   };
   const sql = `SELECT __o.*, ${watched
      .map((c, i) => `${nanCheck(c)} AS ${q(checkOf(i))}`)
      .join(", ")} ${fromSubselect(planned.sql, "__o")}`;
   const label = planned.label ?? planned.queryName;
   return {
      sql,
      checks: watched.map((_, i) => checkOf(i)),
      findings: (row) =>
         watched
            // min() of an empty read is NULL: no row, no NaN.
            .filter((_, i) => {
               const v = row[checkOf(i)];
               return v !== null && v !== undefined && Number(v) === 0;
            })
            .map((c) => ({
               code: "extract-precision-lost",
               severity: "error",
               location: {
                  file: planned.modelPath,
                  line: planned.line,
                  queryName: planned.queryName,
               },
               message: `${label}.${c.name} holds NaN on ${planned.originConnection}, a numeric; the extract stores a numeric as a DECIMAL, which cannot hold NaN`,
               why: "an extract must hold every value exactly, and a DECIMAL holds no NaN",
               fix: [],
            })),
   };
}

/** The origin reads production builds use, by origin connection type; each origin stream adds its own. */
const ORIGIN_READS: ExtractOriginReads = new Map([
   [POSTGRES.type, postgresOriginRead],
]);

/** What an extract run needs of its environment. */
export interface ExtractBuildContext {
   environment: Pick<
      BuildEnvironment,
      "getApiConnection" | "getStorageDestination" | "getEnvironmentPath"
   >;
   /**
    * The schemas managed connection `connection` reads (its `main` and its
    * `readableSchemas`), lower case: a chained build reads only those of
    * the catalog, besides the package's own extracts.
    */
   managedSchemas(connection: string): Promise<ReadonlySet<string>>;
   /**
    * A generation of upstream `target` (lower case) the run neither wrote
    * nor was given: a standalone run's newest of it. Absent: none.
    */
   upstreamGeneration?(target: string): EchoedGeneration | undefined;
   signal?: AbortSignal;
   now?: () => Date;
   /** Test seam for the passthrough (`buildSourceIntoStorage`). */
   deps?: BuildSessionDeps;
   /** Test seam for the origins' exact reads; production reads {@link ORIGIN_READS}. */
   originReads?: ExtractOriginReads;
   /**
    * A standalone run: an incremental build that cannot extend its base
    * ({@link ExtractReseedError}) is built in full, in the same run, rather
    * than failed (a host reseeds its own).
    */
   reseedInRun?: boolean;
}

/** One generation as this run wrote it, for the chained builds after it. */
type Written = EchoedGeneration & { dataAsOf: string };

/**
 * Build each order, upstreams first: the manifest entry of each generation
 * written, by its plan entry's `sourceEntityId`, and each failure.
 */
export async function buildExtracts(
   orders: readonly ExtractBuildOrder[],
   context: ExtractBuildContext,
): Promise<{
   entries: Record<string, ManifestEntry>;
   failures: Record<string, SourceFailure>;
}> {
   const entries: Record<string, ManifestEntry> = {};
   const failures: Record<string, SourceFailure> = {};
   const written = new Map<string, Written>();
   const failed = new Set<string>();
   const byPlanned = new Map(orders.map((o) => [o.planned, o]));
   for (const planned of extractsInBuildOrder([...byPlanned.keys()])) {
      let order = byPlanned.get(planned)!;
      const target = planned.target.toLowerCase();
      try {
         const blocked = planned.upstreams.find((u) => failed.has(u));
         if (blocked) {
            throw new ExtractBuildRefusedError(
               `its upstream ${blocked} failed to build in this run`,
            );
         }
         let outcome: ExtractBuildOutcome;
         try {
            outcome = await buildOne(order, written, context);
         } catch (error) {
            // A standalone run reseeds itself: the same generation, in full.
            if (
               !context.reseedInRun ||
               order.mode !== "incremental" ||
               !(error instanceof ExtractReseedError)
            ) {
               throw error;
            }
            // Never the error's text: it may quote stored values.
            logger.info(
               "Extract incremental build fell back to a full generation",
               {
                  target: planned.target,
                  address: planned.address,
                  generation: order.generation,
                  reason: error.reason,
               },
            );
            order = asFullGeneration(order);
            outcome = await buildOne(order, written, context);
         }
         const entry = extractManifestEntry(outcome);
         entries[planned.sourceEntityId] = entry;
         written.set(target, {
            target: planned.target,
            address: planned.address,
            generation: order.generation,
            table: order.table,
            snapshot: outcome.snapshot,
            ...(order.mode === "incremental" && order.base !== undefined
               ? { base: order.base }
               : {}),
            dataAsOf: outcome.dataAsOf,
         });
      } catch (error) {
         failed.add(target);
         const finding =
            error instanceof ExtractBuildFindingError
               ? error.finding
               : undefined;
         // A failure the contract words (unconfirmed, merge key) carries
         // its message as written.
         const coded =
            error instanceof ExtractUnconfirmedError ||
            (error instanceof ExtractReseedError && error.code)
               ? (error as { code: string; message: string })
               : !(error instanceof ExtractBuildRefusedError) &&
                   (isBuildConflict(error) ||
                      error instanceof ExtractBuildConflictError)
                 ? {
                      // Lost a race to a concurrent build of the address:
                      // nothing was written, and it may be tried again.
                      code: "extract-build-conflict",
                      message: `generation ${order.generation} of ${planned.address} was not written: a concurrent build of ${planned.address} committed first. Build again`,
                   }
                 : undefined;
         failures[planned.sourceEntityId] = {
            sourceEntityId: planned.sourceEntityId,
            sourceName: planned.queryName,
            reason: finding
               ? finding.message
               : coded
                 ? coded.message
                 : arrivedUntaken(error)
                   ? `extract ${planned.target} generation ${order.generation}: a value the origin sent cannot be taken by the copy's column type, so no retry will build it: ${errMessage(error)}`
                   : `extract ${planned.target} generation ${order.generation}: ${errMessage(error)}`,
            ...(finding ? { code: finding.code, extractFinding: finding } : {}),
            ...(coded ? { code: coded.code } : {}),
            materializedTableId: order.instruction.materializedTableId,
            physicalTableName: order.table,
            connectionName: planned.originConnection,
            storageDestinationName: planned.destination?.name,
            retryable:
               coded?.code === "extract-build-conflict" ||
               !(
                  error instanceof ExtractBuildRefusedError ||
                  arrivedUntaken(error) ||
                  deterministic(error)
               ),
         };
      }
   }
   return { entries, failures };
}

/**
 * Whether `error` is DuckDB refusing a value as it arrives from the origin
 * (a cast it cannot make, a 2-D array in a 1-D column): the same rows fail
 * the same way, so it is never retryable.
 */
function arrivedUntaken(error: unknown): boolean {
   return /\bConversion Error\b|does not match the schema/i.test(
      withoutSqlEcho(errMessage(error)),
   );
}

/**
 * `message` with the origin read's SQL echo (DuckDB's quoted `COPY (…) TO
 * STDOUT …` of the extract's SQL) cut out: a literal in the extract's own
 * SQL must not read as a marker that decides `retryable`.
 */
function withoutSqlEcho(message: string): string {
   return message.replace(
      /"?COPY \([\s\S]*\) TO STDOUT(?: \([^)]*\))?;?"?/g,
      '"COPY (…)"',
   );
}

/** Whether the existing classifier reads `error` as deterministic, its SQL echo cut out. */
function deterministic(error: unknown): boolean {
   if (!(error instanceof Error)) return classifyBuildError(error) === false;
   const message = withoutSqlEcho(error.message);
   if (message === error.message) return classifyBuildError(error) === false;
   const copy = Object.create(Object.getPrototypeOf(error)) as Error;
   Object.assign(copy, error);
   Object.defineProperty(copy, "message", { value: message });
   return classifyBuildError(copy) === false;
}

/** `order` as a full generation of the same number: what a standalone run reseeds with. */
function asFullGeneration(order: ExtractBuildOrder): ExtractBuildOrder {
   const table = generationTable(order.planned.address, order.generation);
   return {
      instruction: {
         ...order.instruction,
         physicalTableName: table,
         extract: { generation: order.generation },
      },
      planned: order.planned,
      generation: order.generation,
      mode: "full",
      table,
      upstreamEntries: order.upstreamEntries,
   };
}

/** The destination's connection and the names a build writes there. */
interface Site {
   destinationName: string;
   destinationConnection: ApiConnection;
   environmentPath: string;
   schema: string;
}

function siteOf(order: ExtractBuildOrder, context: ExtractBuildContext): Site {
   const name = order.planned.destination!.name;
   const destinationConnection =
      context.environment.getStorageDestination(name);
   return {
      destinationName: name,
      destinationConnection,
      environmentPath: context.environment.getEnvironmentPath(),
      schema: destinationSchemaOf(destinationConnection),
   };
}

/** `table` in `schema` of the catalog attached as `alias`, quoted. */
const quoted = (alias: string, schema: string, table: string) =>
   quoteManifestTablePath(
      storageTablePath(alias, table, schema),
      STORAGE_DIALECT,
   );

const rowsOf = async (
   session: DuckDBConnection,
   sql: string,
): Promise<Record<string, unknown>[]> =>
   ((await session.runSQL(sql, { rowLimit: 1_000_000 })).rows ?? []) as Record<
      string,
      unknown
   >[];

async function buildOne(
   order: ExtractBuildOrder,
   written: ReadonlyMap<string, Written>,
   context: ExtractBuildContext,
): Promise<ExtractBuildOutcome> {
   const started = Date.now();
   const now = context.now ?? (() => new Date());
   const site = siteOf(order, context);
   const chained = order.planned.upstreams.length > 0;
   const upstreams = chained ? upstreamsOf(order, written, context) : [];
   await refuseWrittenGeneration(order, site, context);
   await ensureAddressHead(order, site, context);
   const readAt = now().toISOString();
   const dataAsOf = chained
      ? chainedDataAsOf(upstreams.map((u) => u.dataAsOf ?? ""))
      : readAt;
   if (dataAsOf === undefined) {
      throw new ExtractBuildRefusedError(
         "an upstream generation it reads has no dataAsOf",
      );
   }
   const result = chained
      ? await buildChained(order, site, upstreams, context)
      : await buildFromOrigin(order, site, context);
   return {
      order,
      dataAsOf,
      builtAt: now().toISOString(),
      snapshot: result.snapshot,
      ...(result.watermark !== undefined
         ? { watermark: result.watermark }
         : {}),
      ...(chained
         ? {
              upstreams: upstreams.map((u) => ({
                 target: u.target,
                 generation: u.generation,
              })),
           }
         : {}),
      schema: result.schema,
      rowCount: result.rowCount,
      buildDurationMs: Date.now() - started,
   };
}

/** Each upstream generation a chained build reads: this run's, else the echoed, else the run's own record. */
function upstreamsOf(
   order: ExtractBuildOrder,
   written: ReadonlyMap<string, Written>,
   context: ExtractBuildContext,
): EchoedGeneration[] {
   return order.planned.upstreams.map((target) => {
      const generation =
         written.get(target) ??
         order.upstreamEntries[target] ??
         context.upstreamGeneration?.(target);
      if (!generation) {
         throw new ExtractBuildRefusedError(
            `no generation of its upstream ${target} is built in this run or named in its instruction's extract.upstreams`,
         );
      }
      return generation;
   });
}

/**
 * Refuse a generation already recorded, as a table or as a tagged
 * snapshot: generations are write-once.
 */
async function refuseWrittenGeneration(
   order: ExtractBuildOrder,
   site: Site,
   context: ExtractBuildContext,
): Promise<void> {
   const { address } = order.planned;
   const own = generationTable(address, order.generation);
   await withDestinationSession(
      site,
      { purpose: "extract_check", readOnly: true, signal: context.signal },
      async (session) => {
         const tables = await rowsOf(
            session,
            `SELECT lower(table_name) AS t FROM duckdb_tables() WHERE lower(database_name) = lower(${sqlText(site.destinationName)}) AND lower(schema_name) = lower(${sqlText(site.schema)}) AND lower(table_name) = ${sqlText(own)}`,
         );
         const tagged = await taggedSnapshots(
            (sql) => rowsOf(session, sql),
            site.destinationName,
            [address],
         );
         if (
            tables.length > 0 ||
            tagged.some((t) => t.generation === order.generation)
         ) {
            throw new ExtractBuildRefusedError(
               `generation ${order.generation} is already written (generations are write-once): build the next one`,
            );
         }
      },
   );
}

const sqlText = (value: string) => `'${value.replace(/'/g, "''")}'`;

/**
 * Make sure the address's head table (domain/extract_snapshots.ts,
 * `headTableName`) exists with its one row, in its own commit: every build
 * of the address rewrites that row in its transaction. Two first builds
 * that both make it conflict, and the one that lost finds it made.
 */
async function ensureAddressHead(
   order: ExtractBuildOrder,
   site: Site,
   context: ExtractBuildContext,
): Promise<void> {
   const head = quoted(
      site.destinationName,
      site.schema,
      headTableName(order.planned.address),
   );
   await withDestinationSession(
      site,
      { purpose: "extract_heads", build: true, signal: context.signal },
      async (session) => {
         try {
            await session.runSQL(headTableSql(head));
         } catch (error) {
            // A concurrent first build made it.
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
 * written (a tagged snapshot of it), rewrite the address's row of the heads
 * table, so a concurrent build of the address cannot also commit, and tag
 * the commit with the generation it writes. Write-once is decided inside
 * the commit, not only before it.
 */
async function claimGeneration(
   session: DuckDBConnection,
   alias: string,
   schema: string,
   address: string,
   generation: number,
   /** This build's nonce, named in its commit message. */
   nonce: string,
): Promise<void> {
   const tagged = await taggedSnapshots((sql) => rowsOf(session, sql), alias, [
      address,
   ]);
   if (tagged.some((t) => t.generation === generation)) {
      throw new ExtractBuildRefusedError(
         `generation ${generation} is already written (generations are write-once): build the next one`,
      );
   }
   await session.runSQL(
      claimHeadSql(quoted(alias, schema, headTableName(address)), generation),
   );
   await session.runSQL(tagCommitSql(alias, address, generation, nonce));
}

/**
 * The snapshot a build of `generation` of `address` committed onto `table`:
 * the one its tag names that changed that table. A commit that landed but
 * cannot be confirmed so is {@link ExtractUnconfirmedError}.
 */
async function committedSnapshot(
   session: DuckDBConnection,
   alias: string,
   schema: string,
   table: string,
   address: string,
   generation: number,
): Promise<number> {
   const run = (sql: string) => rowsOf(session, sql);
   let found: number[] = [];
   try {
      const tagged = (await taggedSnapshots(run, alias, [address])).filter(
         (t) => t.generation === generation,
      );
      const changing = new Set(
         (await snapshotsChanging(
            run,
            alias,
            schema,
            table,
            metadataCatalogRef(alias, undefined),
         )) ?? [],
      );
      found = tagged.map((t) => t.snapshot).filter((s) => changing.has(s));
   } catch {
      found = [];
   }
   if (found.length !== 1) {
      throw new ExtractUnconfirmedError(
         unconfirmedMessage(address, generation),
      );
   }
   return found[0];
}

/** What a build wrote, before it is an outcome. */
interface Written1 {
   snapshot: number;
   watermark?: string;
   schema: { name: string; type: string }[];
   rowCount: number | null;
}

/** A generation read from the extract query's origin. */
async function buildFromOrigin(
   order: ExtractBuildOrder,
   site: Site,
   context: ExtractBuildContext,
): Promise<Written1> {
   const { planned } = order;
   const origin = context.environment.getApiConnection(
      planned.originConnection,
   );
   if (!ORIGIN_BUILDS.has(origin.type ?? "")) {
      throw new ExtractBuildRefusedError(
         `its origin ${planned.originConnection} is a ${origin.type ?? "unknown"} connection, which no extract build reads yet (Postgres, BigQuery and Snowflake do)`,
      );
   }
   // The origin's exact read, when it has one: its SQL, and the checks the
   // build reads and leaves out of the copy.
   const read = (context.originReads ?? ORIGIN_READS).get(origin.type ?? "")?.(
      planned,
   ) ?? { sql: planned.sql, checks: [], findings: () => [] };
   const common = {
      destinationName: site.destinationName,
      destinationConnection: site.destinationConnection,
      sourceConnection: origin,
      buildSQL: read.sql,
      physicalTableName: order.table,
      environmentPath: site.environmentPath,
      ...(context.signal ? { signal: context.signal } : {}),
      ...(context.deps ? { deps: context.deps } : {}),
   };
   const checks = new Set(read.checks);
   if (order.mode === "full") {
      let claimed = false;
      let committed = false;
      const built = await buildSourceIntoStorage({
         ...common,
         declaredColumns: planned.columns,
         extract: {
            beforeCommit: async (session, alias) => {
               // In the transaction: a finding rolls the table back.
               const target = quoted(alias, site.schema, order.table);
               await refuseOnFindings(session, target, read);
               for (const check of read.checks) {
                  await session.runSQL(
                     `ALTER TABLE ${target} DROP COLUMN ${quoteIdentifier(check, STORAGE_DIALECT)}`,
                  );
               }
               await claimGeneration(
                  session,
                  alias,
                  site.schema,
                  planned.address,
                  order.generation,
                  nonceOf(order),
               );
               claimed = true;
            },
            // Its own COMMIT returned: this build's generation landed.
            afterCommit: () => {
               committed = true;
            },
         },
      }).catch(async (error: unknown) => {
         // A lost race is a conflict, whatever else landed.
         if (isBuildConflict(error)) throw error;
         // A step after this build's own COMMIT returned: its generation
         // is reported, never failed as retryable.
         if (committed) {
            afterCommitFailed(order, error);
            return undefined;
         }
         // Claimed but no COMMIT reply: it may have landed.
         if (claimed && (await landedWithoutReply(order, site))) {
            afterCommitFailed(order, error);
            return undefined;
         }
         throw error;
      });
      const snapshot = await withDestinationSession(
         site,
         { purpose: "extract_check", readOnly: true, signal: context.signal },
         (session) =>
            committedSnapshot(
               session,
               site.destinationName,
               site.schema,
               order.table,
               planned.address,
               order.generation,
            ),
      ).catch((error: unknown) => {
         throw error instanceof ExtractUnconfirmedError
            ? error
            : new ExtractUnconfirmedError(
                 unconfirmedMessage(planned.address, order.generation),
              );
      });
      return {
         snapshot,
         schema: (built?.schema ?? []).flatMap((c) =>
            c.name && c.type && !checks.has(c.name)
               ? [{ name: c.name, type: c.type }]
               : [],
         ),
         rowCount: built?.rowCount ?? null,
      };
   }
   let applied: Written1 | undefined;
   await buildSourceIntoStorage({
      ...common,
      incremental: {
         plan: async ({ session, sourceType, handle }) => {
            applied = await commitDelta(
               order,
               site,
               session,
               read,
               (deltaSQL) =>
                  (context.deps?.read ?? issuePassthroughRead)(
                     session,
                     sourceType,
                     handle,
                     deltaSQL,
                     undefined,
                  ).then((read) => read.selectSQL),
            );
            return { refresh: "delta", readCost: null };
         },
         afterSeed: async () => undefined,
      },
   }).catch((error: unknown) => {
      // The delta committed and was confirmed; a step after it failed.
      if (applied === undefined) throw error;
      afterCommitFailed(order, error);
   });
   return applied!;
}

/** Each build's nonce, which its commit message names (domain/extract_snapshots.ts, `tagCommitSql`). */
const buildNonces = new WeakMap<ExtractBuildOrder, string>();

/** `order`'s build nonce, made on first use. */
function nonceOf(order: ExtractBuildOrder): string {
   let nonce = buildNonces.get(order);
   if (!nonce) {
      nonce = randomUUID();
      buildNonces.set(order, nonce);
   }
   return nonce;
}

/** A build that lost to a concurrent build of its generation (`extract-build-conflict`). */
export class ExtractBuildConflictError extends Error {}

/** How long the lost-reply probe may take: its own bound, never the run's cancel. */
const LANDED_PROBE_TIMEOUT_MS = 30_000;

/**
 * Whether `order`'s generation landed though its COMMIT's reply was lost:
 * a snapshot tagged as its generation, with this build's nonce, changed its
 * table. One tagged with another build's nonce is that build's: this build
 * lost the race ({@link ExtractBuildConflictError}). False when none is
 * there (nothing committed: the error stands). A probe that cannot answer
 * is {@link ExtractUnconfirmedError}, never a retryable failure of what may
 * have committed. It runs on its own bound, never the run's cancel signal:
 * a cancel must not burn a generation that landed.
 */
async function landedWithoutReply(
   order: ExtractBuildOrder,
   site: Site,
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
            const run = (sql: string) => rowsOf(session, sql);
            const tagged = (
               await taggedSnapshots(run, site.destinationName, [address])
            ).filter((t) => t.generation === order.generation);
            if (tagged.length === 0) return "none" as const;
            const changing = new Set(
               (await snapshotsChanging(
                  run,
                  site.destinationName,
                  site.schema,
                  order.table,
                  metadataCatalogRef(site.destinationName, undefined),
               )) ?? [],
            );
            const mine = nonceOf(order);
            const own = tagged.filter((t) => t.nonce === mine);
            if (own.some((t) => changing.has(t.snapshot))) {
               return "own" as const;
            }
            // Its own tag on a snapshot that did not change its table: what
            // it committed cannot be read back.
            if (own.length > 0) return "unconfirmed" as const;
            return "other" as const;
         },
      );
   } catch {
      throw new ExtractUnconfirmedError(
         unconfirmedMessage(address, order.generation),
      );
   }
   if (verdict === "unconfirmed") {
      throw new ExtractUnconfirmedError(
         unconfirmedMessage(address, order.generation),
      );
   }
   if (verdict === "other") {
      throw new ExtractBuildConflictError(
         `generation ${order.generation} of ${address} was committed by another build`,
      );
   }
   return verdict === "own";
}

/** Log a failure after a generation's commit, which the generation outlives. */
function afterCommitFailed(order: ExtractBuildOrder, error: unknown): void {
   logger.warn("An extract generation committed, but a step after it failed", {
      target: order.planned.target,
      address: order.planned.address,
      generation: order.generation,
      // The class only: a driver's text can echo SQL or values.
      error: error instanceof Error ? error.name : typeof error,
   });
}

/**
 * A chained generation: computed in the destination's session from the
 * upstream generations it reads, each renamed to its table and pinned to
 * its snapshot, and held first to the package's extract-bound scope: the
 * upstreams' tables, and nothing else of the catalog.
 */
async function buildChained(
   order: ExtractBuildOrder,
   site: Site,
   upstreams: readonly EchoedGeneration[],
   context: ExtractBuildContext,
): Promise<Written1> {
   const { planned } = order;
   const renames = new Map<string, string>();
   for (const u of upstreams) renames.set(u.address, u.table);
   const extractSchema = site.schema.toLowerCase();
   const renamed = renameIdentifiers(planned.sql, renames, extractSchema);
   const read = await boundCatalogReads(renamed, {
      catalog: site.destinationName.toLowerCase(),
      schemas: await context.managedSchemas(planned.connection),
      extractSchema: site.schema.toLowerCase(),
      extracts: new Set(upstreams.map((u) => u.table)),
   });
   if ("refused" in read) {
      throw new ExtractBuildRefusedError(
         `its query reads ${read.refused}, which a chained extract may not: it reads only the package's own extracts`,
      );
   }
   if (read.reads.moved.length > 0) {
      throw new ExtractBuildRefusedError(
         "its query reads a table of the managed database besides the package's own extracts, which a chained build does not read yet",
      );
   }
   return withDestinationSession(
      site,
      { purpose: "extract_build", build: true, signal: context.signal },
      async (session) => {
         // Each upstream generation is read at the snapshot the catalog
         // tags as its own, never at a version an echoed entry names
         // otherwise, nor at its table's head, which later generations
         // built on it have moved.
         const tagged = await taggedSnapshots(
            (q) => rowsOf(session, q),
            site.destinationName,
            upstreams.map((u) => u.address),
         );
         const pinned = new Map<string, { table: string; snapshot?: number }>();
         for (const u of upstreams) {
            const own = tagged.find(
               (t) => t.address === u.address && t.generation === u.generation,
            );
            if (u.snapshot !== undefined && own?.snapshot !== u.snapshot) {
               throw new ExtractBuildRefusedError(
                  `its upstream ${u.target}'s generation ${u.generation} is not at snapshot ${u.snapshot} in the catalog`,
               );
            }
            pinned.set(u.address, {
               table: u.table,
               ...(own ? { snapshot: own.snapshot } : {}),
            });
         }
         const sql = renameIdentifiers(planned.sql, pinned, extractSchema);
         if (order.mode === "incremental") {
            return commitDelta(
               order,
               site,
               session,
               { sql, checks: [], findings: () => [] },
               async (d) => d,
            );
         }
         const target = quoted(site.destinationName, site.schema, order.table);
         const schema = await createTableAndDescribe(session, target, sql, {
            writeOnce: true,
            beforeCommit: () =>
               claimGeneration(
                  session,
                  site.destinationName,
                  site.schema,
                  planned.address,
                  order.generation,
                  nonceOf(order),
               ),
         });
         return {
            snapshot: await committedSnapshot(
               session,
               site.destinationName,
               site.schema,
               order.table,
               planned.address,
               order.generation,
            ),
            schema: schema.flatMap((c) =>
               c.name && c.type ? [{ name: c.name, type: c.type }] : [],
            ),
            rowCount: await countOf(session, target),
         };
      },
   );
}

/**
 * Fail the build with the first finding `read`'s checks raise over the rows
 * of `relation` (the table being written, or a delta's stage), in the
 * transaction that writes them, so nothing of it commits.
 */
async function refuseOnFindings(
   session: DuckDBConnection,
   relation: string,
   read: ExtractOriginRead,
): Promise<void> {
   if (read.checks.length === 0) return;
   const [row] = await rowsOf(
      session,
      `SELECT ${read.checks
         .map((c) => {
            const q = quoteIdentifier(c, STORAGE_DIALECT);
            return `min(${q}) AS ${q}`;
         })
         .join(", ")} FROM ${relation}`,
   );
   const [finding] = read.findings(row ?? {});
   if (finding) throw new ExtractBuildFindingError(finding);
}

/** The rows a table holds now, or null when they cannot be counted. */
async function countOf(
   session: DuckDBConnection,
   target: string,
): Promise<number | null> {
   try {
      const rows = await rowsOf(session, `SELECT count(*) AS n FROM ${target}`);
      const n = Number(rows[0]?.n);
      return Number.isFinite(n) ? n : null;
   } catch {
      return null;
   }
}

/**
 * The incremental commit, on a session holding the destination attached
 * under its own name: one transaction that checks the head, derives the
 * high-water mark from the base snapshot's data, reads the delta (`read`'s
 * SQL bounded on the watermark, which `readDelta` turns into a SELECT this
 * session runs), checks its merge keys, applies it, and claims and tags its
 * generation. One that cannot extend its base is {@link ExtractReseedError}.
 */
async function commitDelta(
   order: ExtractBuildOrder,
   site: Site,
   session: IsolatedSessionConnection,
   read: ExtractOriginRead,
   readDelta: (deltaSQL: string) => Promise<string>,
): Promise<Written1> {
   const { planned } = order;
   const incremental = planned.incremental!;
   const base = order.baseEntry!;
   const alias = site.destinationName;
   const target = quoted(alias, site.schema, order.table);
   const run = (sql: string) => rowsOf(session, sql);
   const column = planned.columns.find((c) => c.name === incremental.watermark);
   if (column === undefined) {
      throw new ExtractBuildRefusedError(
         `its watermark= ${incremental.watermark} is not an output column of ${planned.queryName}`,
      );
   }
   const watermarkType = watermarkTypeOf(column.type, column.originType);
   const chained = planned.upstreams.length > 0;
   // The origin's own type decides its literal (a BigQuery DATETIME's is
   // `DATETIME '…'`); a chained delta reads the copy, which has none.
   const originType = chained ? undefined : column.originType;
   const dialect = chained ? STORAGE_DIALECT : planned.originDialect;
   const watermark = quoteIdentifier(incremental.watermark, STORAGE_DIALECT);
   let claimed = false;
   await inTransaction(session, target, async () => {
      // The snapshot it extends: the base entry's, or, for a full base whose
      // entry names none, the one its build tagged. Read in the
      // transaction: the head compared below is the head this commit lands
      // on.
      const tagged = await taggedSnapshots(run, alias, [planned.address]);
      const baseSnapshot =
         base.snapshot ??
         tagged.find(
            (t) => t.generation === base.generation && base.base === undefined,
         )?.snapshot;
      if (baseSnapshot === undefined) {
         throw new ExtractReseedError(
            `the snapshot of its base generation ${base.generation} is not known (its entry names none, and its build left no tag): reseed with a full generation`,
            "base_snapshot_missing",
         );
      }
      const exists = await run(
         `SELECT 1 FROM ducklake_snapshots(${sqlText(alias)}) WHERE snapshot_id = ${baseSnapshot}`,
      );
      if (exists.length === 0) {
         throw new ExtractReseedError(
            `base generation ${base.generation}'s snapshot ${baseSnapshot} does not exist on ${order.table}: reseed with a full generation`,
            "base_snapshot_missing",
         );
      }
      const head = await tableHead(
         run,
         alias,
         site.schema,
         order.table,
         metadataCatalogRef(alias, undefined),
      );
      if (head !== baseSnapshot) {
         throw new ExtractReseedError(
            `${order.table}'s head is snapshot ${String(head)}, not base generation ${base.generation}'s snapshot ${baseSnapshot}: an incremental generation extends the table's head; reseed with a full generation`,
            "head_mismatch",
         );
      }
      // The high-water mark, from the data the base holds, less lookback=;
      // never the watermark an entry echoes. NULL when every stored
      // watermark is: the delta is then every origin row.
      const [mark] = await run(
         markSql(target, baseSnapshot, incremental.watermark, watermarkType, {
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
         deltaSql(
            read.sql,
            originColumn,
            text === undefined
               ? undefined
               : watermarkLiteral(watermarkType, text, dialect, originType),
            boundOf(watermarkType, originColumn, dialect),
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
         // A delta that meets a value the copy cannot hold fails here,
         // before it writes anything.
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
            // Every stored watermark NULL: the delta is every origin row.
            await session.runSQL(`DELETE FROM ${target}`);
         } else {
            // The range it read is replaced whole, NULL watermarks
            // included: a row gone at the origin goes from the copy too.
            await session.runSQL(
               `DELETE FROM ${target} WHERE ${deltaPredicate(
                  watermark,
                  watermarkLiteral(watermarkType, text, STORAGE_DIALECT),
                  boundOf(watermarkType, watermark, STORAGE_DIALECT),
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
         alias,
         site.schema,
         planned.address,
         order.generation,
         nonceOf(order),
      );
      claimed = true;
   }).catch(async (error: unknown) => {
      // A lost race is a conflict; a claimed commit whose reply was lost
      // may have landed, and is then this build's generation.
      if (isBuildConflict(error) || !claimed) throw error;
      if (!(await landedWithoutReply(order, site))) throw error;
      logger.warn("An extract generation committed with no reply", {
         target: planned.target,
         address: planned.address,
         generation: order.generation,
      });
   });
   // Committed: whatever fails from here never reports the generation as a
   // retryable failure. Its snapshot unconfirmed is ExtractUnconfirmedError;
   // what it reached and its columns are best-effort.
   const snapshot = await committedSnapshot(
      session,
      alias,
      site.schema,
      order.table,
      planned.address,
      order.generation,
   ).catch((error: unknown) => {
      throw error instanceof ExtractUnconfirmedError
         ? error
         : new ExtractUnconfirmedError(
              unconfirmedMessage(planned.address, order.generation),
           );
   });
   return {
      snapshot,
      ...(await reachedAt(run, target, watermark, watermarkType, snapshot)),
   };
}

/**
 * What a committed delta reached, best-effort: the echoed high-water mark
 * (the mark a next build derives: over finite values only), its row count
 * and its columns. A failure leaves each out; it never fails the
 * committed generation.
 */
async function reachedAt(
   run: (sql: string) => Promise<Record<string, unknown>[]>,
   target: string,
   watermark: string,
   watermarkType: string,
   snapshot: number,
): Promise<Omit<Written1, "snapshot">> {
   const finite = nonFiniteWatermarkSql(
      watermarkType,
      watermark,
      STORAGE_DIALECT,
   );
   const [reached] = await run(
      `SELECT max(${watermark})${finite ? ` FILTER (WHERE NOT (${finite}))` : ""}::VARCHAR AS hwm, count(*) AS n FROM ${target} AT (VERSION => ${snapshot})`,
   ).catch(() => [] as Record<string, unknown>[]);
   const described = await run(`DESCRIBE ${target}`).catch(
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
 * key would drop or double rows. {@link ExtractReseedError} with code
 * `extract-merge-key-invalid`.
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

/**
 * A standalone (`auto`) run's extract orders: one per extract it may build
 * (not refused, with a destination, named by `sourceNames` when given),
 * each writing generation {@link autoGeneration} (one past every generation
 * its prior entries, the destination's tables and the catalog's tagged
 * snapshots know). An incremental extract whose newest prior generation's
 * table is still held extends it (`autoMode`), else it writes in full. Its
 * upstreams' generations are this run's, or their newest prior ones.
 */
export async function autoExtractOrders(
   planned: readonly PlannedExtract[],
   prior: Readonly<Record<string, ManifestEntry>>,
   context: Pick<ExtractBuildContext, "environment" | "signal"> & {
      runId: string;
      reseed: boolean;
      sourceNames?: readonly string[] | null;
   },
): Promise<ExtractBuildOrder[]> {
   const wanted = planned.filter(
      (p) =>
         !p.refusal &&
         p.destination &&
         (!context.sourceNames ||
            context.sourceNames.length === 0 ||
            context.sourceNames.includes(p.queryName)),
   );
   const orders: ExtractBuildOrder[] = [];
   for (const p of wanted) {
      const name = p.destination!.name;
      const destinationConnection =
         context.environment.getStorageDestination(name);
      const site: Site = {
         destinationName: name,
         destinationConnection,
         environmentPath: context.environment.getEnvironmentPath(),
         schema: destinationSchemaOf(destinationConnection),
      };
      const prior0 = Object.values(prior)
         .filter((e) => e.extract?.address === p.address)
         .sort(
            (a, b) =>
               (b.extract?.generation ?? 0) - (a.extract?.generation ?? 0),
         )[0];
      const { listed, tagged, head } = await withDestinationSession(
         site,
         { purpose: "extract_check", readOnly: true, signal: context.signal },
         async (session) => ({
            listed: (
               await rowsOf(
                  session,
                  `SELECT lower(table_name) AS t FROM duckdb_tables() WHERE lower(database_name) = lower(${sqlText(name)}) AND lower(schema_name) = lower(${sqlText(site.schema)}) AND starts_with(lower(table_name), ${sqlText(`${p.address}__g`)})`,
               )
            ).map((r) => String(r.t)),
            tagged: await taggedSnapshots((sql) => rowsOf(session, sql), name, [
               p.address,
            ]),
            // The head of the newest prior generation's table, which an
            // incremental build must extend.
            head:
               prior0?.physicalTableName !== undefined
                  ? await tableHead(
                       (sql) => rowsOf(session, sql),
                       name,
                       site.schema,
                       prior0.physicalTableName,
                       metadataCatalogRef(name, undefined),
                    ).catch(() => undefined)
                  : undefined,
         }),
      );
      const echoed = (address: string, target: string, destination: string) =>
         Object.values(prior)
            .filter((e) => e.extract?.address === address)
            .flatMap((e) => {
               const read = readEchoedGeneration(e, {
                  target,
                  address,
                  destination,
               });
               return "problem" in read ? [] : [read];
            })
            .sort((a, b) => b.generation - a.generation);
      const mine = echoed(p.address, p.target, name);
      const generation = autoGeneration(p.address, {
         stored: mine.map((g) => g.generation),
         listed,
         tagged: tagged.map((t) => t.generation),
      });
      // A full generation when the newest prior one cannot be extended: its
      // table's head is not its snapshot (a later commit moved it), or the
      // catalog tags a newer generation than this run's records know.
      const extendable =
         mine[0] !== undefined &&
         mine[0].snapshot !== undefined &&
         head === mine[0].snapshot &&
         !tagged.some((t) => t.generation > mine[0].generation);
      const mode = autoMode(p, extendable ? mine[0] : undefined, {
         reseed: context.reseed,
         tableHeld: (table) => listed.includes(table),
      });
      const upstreamEntries: Record<string, EchoedGeneration> = {};
      for (const target of p.upstreams) {
         const upstream = planned.find(
            (u) => u.target.toLowerCase() === target,
         );
         const newest =
            upstream?.destination &&
            echoed(
               upstream.address,
               upstream.target,
               upstream.destination.name,
            )[0];
         if (newest) upstreamEntries[target] = newest;
      }
      const table =
         mode.mode === "incremental"
            ? mine[0].table
            : generationTable(p.address, generation);
      orders.push({
         instruction: {
            sourceEntityId: p.sourceEntityId,
            materializedTableId: `${context.runId}:${p.address}__g${generation}`,
            physicalTableName: table,
            destination: name,
            extract: {
               generation,
               ...(mode.mode === "incremental"
                  ? { mode: "incremental", base: { generation: mode.base } }
                  : {}),
            },
         } as ExtractBuildOrder["instruction"],
         planned: p,
         generation,
         mode: mode.mode,
         ...(mode.mode === "incremental"
            ? { base: mode.base, baseEntry: mine[0] }
            : {}),
         table,
         upstreamEntries,
      });
   }
   return orders;
}
