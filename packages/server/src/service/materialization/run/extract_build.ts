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
 *   the range), writes the table's concurrency marker and tags the commit.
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
   type PlannedExtract,
   type EchoedGeneration,
   type ExtractBuildOrder,
   type ExtractBuildOutcome,
} from "../domain/extract_generation";
import {
   markTableSql,
   tableHead,
   tagCommitSql,
   taggedSnapshots,
} from "../domain/extract_snapshots";
import {
   destinationSchemaOf,
   storageTablePath,
} from "../domain/storage_table_path";
import type { ManifestEntry, SourceFailure } from "../domain/types";
import type { BuildEnvironment } from "./build_upstreams";
import {
   canonicalBoundValue,
   deltaSelect,
   renderSqlBound,
   type WatermarkBound,
} from "./incremental_apply";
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

/** The origin reads production builds use: none yet; each origin stream adds its own. */
const ORIGIN_READS: ExtractOriginReads = new Map();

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
      const order = byPlanned.get(planned)!;
      const target = planned.target.toLowerCase();
      try {
         const blocked = planned.upstreams.find((u) => failed.has(u));
         if (blocked) {
            throw new ExtractBuildRefusedError(
               `its upstream ${blocked} failed to build in this run`,
            );
         }
         const outcome = await buildOne(order, written, context);
         const entry = extractManifestEntry(outcome);
         entries[planned.sourceEntityId] = entry;
         written.set(target, {
            target: planned.target,
            address: planned.address,
            generation: order.generation,
            table: order.table,
            ...(outcome.snapshot !== undefined
               ? { snapshot: outcome.snapshot }
               : {}),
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
         failures[planned.sourceEntityId] = {
            sourceEntityId: planned.sourceEntityId,
            sourceName: planned.queryName,
            reason: finding
               ? finding.message
               : `extract ${planned.target} generation ${order.generation}: ${errMessage(error)}`,
            ...(finding ? { code: finding.code, extractFinding: finding } : {}),
            materializedTableId: order.instruction.materializedTableId,
            physicalTableName: order.table,
            connectionName: planned.originConnection,
            storageDestinationName: planned.destination?.name,
            retryable: !(error instanceof ExtractBuildRefusedError),
         };
      }
   }
   return { entries, failures };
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
   ((await session.runSQL(sql)).rows ?? []) as Record<string, unknown>[];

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
      ...(result.snapshot !== undefined ? { snapshot: result.snapshot } : {}),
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

/** The snapshot a build of `generation` of `address` committed, found by its tag. */
async function committedSnapshot(
   session: DuckDBConnection,
   alias: string,
   address: string,
   generation: number,
): Promise<number> {
   const tagged = (
      await taggedSnapshots((sql) => rowsOf(session, sql), alias, [address])
   ).filter((t) => t.generation === generation);
   if (tagged.length !== 1) {
      throw new Error(
         `the snapshot its commit tagged as generation ${generation} was not found once in the catalog`,
      );
   }
   return tagged[0].snapshot;
}

/** What a build wrote, before it is an outcome. */
interface Written1 {
   snapshot?: number;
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
               await session.runSQL(
                  tagCommitSql(alias, planned.address, order.generation),
               );
            },
         },
      });
      const snapshot = await withDestinationSession(
         site,
         { purpose: "extract_check", readOnly: true, signal: context.signal },
         (session) =>
            committedSnapshot(
               session,
               site.destinationName,
               planned.address,
               order.generation,
            ),
      );
      return {
         snapshot,
         schema: built.schema.flatMap((c) =>
            c.name && c.type && !checks.has(c.name)
               ? [{ name: c.name, type: c.type }]
               : [],
         ),
         rowCount: built.rowCount,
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
   });
   return applied!;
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
            beforeCommit: async () => {
               await session.runSQL(
                  tagCommitSql(
                     site.destinationName,
                     planned.address,
                     order.generation,
                  ),
               );
            },
         });
         return {
            snapshot: await committedSnapshot(
               session,
               site.destinationName,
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
 * high-water mark, reads the delta (`sourceSQL` bounded on the watermark,
 * which `readDelta` turns into a SELECT this session runs), applies it, marks
 * the table and tags the commit.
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
   const watermarkType = planned.columns.find(
      (c) => c.name === incremental.watermark,
   )?.type;
   if (watermarkType === undefined) {
      throw new ExtractBuildRefusedError(
         `its watermark= ${incremental.watermark} is not an output column of ${planned.queryName}`,
      );
   }
   if (
      incremental.mergeKey !== undefined &&
      !planned.columns.some((c) => c.name === incremental.mergeKey)
   ) {
      throw new ExtractBuildRefusedError(
         `its merge_key= ${incremental.mergeKey} is not an output column of ${planned.queryName}`,
      );
   }
   const chained = planned.upstreams.length > 0;
   const dialect = chained ? STORAGE_DIALECT : planned.originDialect;
   const watermark = quoteIdentifier(incremental.watermark, STORAGE_DIALECT);
   await inTransaction(session, target, async () => {
      // The snapshot it extends: the base entry's, or the one that created
      // the table for a full base. Read in the transaction: the head
      // compared below is the head this commit lands on.
      const tagged = await taggedSnapshots(run, alias, [planned.address]);
      const baseSnapshot =
         base.snapshot ??
         tagged.find(
            (t) => t.generation === base.generation && base.base === undefined,
         )?.snapshot;
      if (baseSnapshot === undefined) {
         throw new ExtractBuildRefusedError(
            `the snapshot that created its base generation ${base.generation}'s table is not known (its build left no tag): reseed with a full generation`,
         );
      }
      const exists = await run(
         `SELECT 1 FROM ducklake_snapshots(${sqlText(alias)}) WHERE snapshot_id = ${baseSnapshot}`,
      );
      if (exists.length === 0) {
         throw new ExtractBuildRefusedError(
            `base generation ${base.generation}'s snapshot ${baseSnapshot} does not exist on ${order.table}: reseed with a full generation`,
         );
      }
      const head = await tableHead(run, alias, site.schema, order.table);
      if (head !== baseSnapshot) {
         throw new ExtractBuildRefusedError(
            `${order.table}'s head is snapshot ${String(head)}, not base generation ${base.generation}'s snapshot ${baseSnapshot}: an incremental generation extends the table's head; reseed with a full generation`,
         );
      }
      // The high-water mark, from the data the base holds.
      const [mark] = await run(
         `SELECT max(${watermark}) AS hwm FROM ${target} AT (VERSION => ${baseSnapshot})`,
      );
      const start =
         mark?.hwm === null || mark?.hwm === undefined
            ? undefined
            : lowerBound(
                 canonicalBoundValue(watermarkType, mark.hwm),
                 incremental.lookbackSeconds,
              );
      const deltaSQL = start
         ? deltaSelect({
              dialect,
              sourceSQL: read.sql,
              watermarkName: incremental.watermark,
              start,
              end: undefined,
           })
         : read.sql;
      const select = await readDelta(deltaSQL);
      const staged = quoteIdentifier(
         `__extract_delta_${planned.address}_${order.generation}`,
         STORAGE_DIALECT,
      );
      await session.runSQL(`CREATE TEMP TABLE ${staged} AS (${select})`);
      try {
         // A delta that meets a value the copy cannot hold fails here,
         // before it writes anything.
         await refuseOnFindings(session, staged, read);
         if (incremental.mergeKey !== undefined) {
            const key = quoteIdentifier(incremental.mergeKey, STORAGE_DIALECT);
            await session.runSQL(
               `DELETE FROM ${target} WHERE ${key} IN (SELECT ${key} FROM ${staged})`,
            );
         } else if (start) {
            // The range it read is replaced whole: a row gone at the origin
            // goes from the copy too.
            await session.runSQL(
               `DELETE FROM ${target} WHERE ${watermark} >= ${renderSqlBound(start, STORAGE_DIALECT)}`,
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
      // The concurrency marker: of two builds on this head, only the first
      // commits (domain/extract_snapshots.ts).
      await session.runSQL(
         markTableSql(target, planned.address, order.generation),
      );
      await session.runSQL(
         tagCommitSql(alias, planned.address, order.generation),
      );
   });
   const snapshot = await committedSnapshot(
      session,
      alias,
      planned.address,
      order.generation,
   );
   const [reached] = await run(
      `SELECT max(${watermark})::VARCHAR AS hwm, count(*) AS n FROM ${target} AT (VERSION => ${snapshot})`,
   );
   const described = await run(`DESCRIBE ${target}`);
   return {
      snapshot,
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
      const { listed, tagged } = await withDestinationSession(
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
      const mode = autoMode(p, mine[0], {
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

/** The bound `lookbackSeconds` below a high-water mark; a number's is the mark itself. */
export function lowerBound(
   mark: WatermarkBound,
   lookbackSeconds: number | undefined,
): WatermarkBound {
   if (!lookbackSeconds) return mark;
   if (mark.malloyType === "timestamp") {
      const at = Date.parse(`${mark.value.replace(" ", "T")}Z`);
      if (Number.isNaN(at)) return mark;
      return {
         malloyType: "timestamp",
         value: new Date(at - lookbackSeconds * 1000)
            .toISOString()
            .slice(0, 19)
            .replace("T", " "),
      };
   }
   if (mark.malloyType === "date") {
      const at = Date.parse(`${mark.value}T00:00:00Z`);
      if (Number.isNaN(at)) return mark;
      const days = Math.ceil(lookbackSeconds / 86400);
      return {
         malloyType: "date",
         value: new Date(at - days * 86400_000).toISOString().slice(0, 10),
      };
   }
   return mark;
}
