// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Simulated materialization's build: a package's run taken up to execution,
 * every artifact a build emits made except the data. The package's plan is
 * made as a run's is, its instructions derived as an auto-run
 * derives them (the real addresses and physical names), and each table's
 * build SQL rendered over the database tables the run would build before it.
 * Its columns are predicted from the build's stored-type rules over the
 * build SQL's output as the warehouse describes it, never run
 * (`simulated_columns.ts`); its strings' collations are read off that SQL
 * the way a build's contract capture reads them (`WHERE false`); its
 * contract is the real contract writer's over those predictions. Each
 * table's manifest entry is the one a commit would write, with
 * `mode: simulated`, and `builtAt` and `dataAsOf` set to the simulated
 * build's time.
 *
 * Nothing is written: no table, ledger row, run record or manifest commit.
 * The reads it makes are the metadata reads a bind and a build's contract
 * capture make, on the author's own connections, cached by table address
 * until an explicit reload ({@link SimulationCache}).
 */

import { STORED_ADDRESS_SCHEME } from "../address/stored_address";
import type {
   Connection as MalloyConnection,
   PersistSource,
} from "@malloydata/malloy";
import type { components } from "../../api";
import { errorCodeOf } from "../../error_code";
import { withoutMetrics } from "../../telemetry";
import { SERVER_VERSION } from "../../version";
import { exploreOf, outputColumnsOf } from "../model/ir/compiled_model";
import { TablePath } from "../core/quoting";
import { parseSourceID } from "../core/source_identity";
import { nextRefreshTimestamp, readSqlSchema } from "../inputs/schema_reader";
import {
   BINARY_COLLATION,
   type Collation,
   type TableCollations,
} from "./domain/collation";
import {
   type ColumnContract,
   dialectReadsCollations,
} from "./domain/column_contract";
import { underCompilerKeys } from "./domain/binding";
import type { ManifestEntry, ObservedColumns } from "./domain/types";
import { upstreamTypesOf } from "./domain/upstream_schemas";
import { sourcesInDependencyOrder } from "./domain/compiled_build_plan";
import {
   builtCollationIdentities,
   describedNativeTypes,
   liveCollationsOf,
} from "./run/column_contract_capture";
import { capabilitiesOf, readsCollationsPerDataset } from "./domain/dialect";
import {
   containerOfTableName,
   type TargetContainerReading,
} from "./domain/target_containers";
import { readTargetContainer } from "./run/target_container_read";
import { connectionConfigOf } from "../connections/connection_type";
import { PUBLISHER } from "../connections/types/publisher";
import { BigQueryCatalog, columnKey } from "./serve/collation/bigquery";
import { catalogIO } from "./serve/collation/catalog_io";
import { readsDescribedNativeTypes } from "./run/warehouse_sql";
import {
   buildSQLOf,
   type PackageToRun,
   planForRun,
   type RunPlan,
} from "./run/run_plan";
import { strictMissSourceId } from "./run/build_upstreams";
import { overStoredSource } from "./run/rollup_key_checks";
import { deriveSelfInstructions } from "./run/run_instructions";
import { pairLeafRefusal, pairLeafReliance } from "./run/pair_leaf_gate";
import {
   predictedCollations,
   predictedObservedColumns,
   predictStoredColumns,
   type PredictedColumn,
   type PredictionMethod,
   simulatedContract,
} from "./simulated_columns";
import {
   predictInlineRefusal,
   predictKeys,
   type PredictedKey,
   ReadBudget,
   simulationFacts,
   type SimulationNote,
   TIMED_OUT,
} from "./simulation_facts";

type MaterializationFact = components["schemas"]["MaterializationFact"];

/** The longest one metadata read of a simulation may take. */
const READ_TIMEOUT_MS = 15_000;
/** The longest all of one simulation's metadata reads may take together. */
const READ_BUDGET_MS = 120_000;

/** One table a simulated build predicts. */
interface SimulatedTable {
   /** The table's content address (`sourceEntityId`). */
   address: string;
   sourceID: string;
   sourceName: string;
   /** The source's warehouse connection. */
   connectionName: string;
   /** The source's warehouse dialect. */
   dialect: string;
   physicalTableName: string;
   /** What a build would run: the CTAS's SELECT. */
   buildSQL: string;
   /**
    * The SQL its reads were made over: the build SQL with every stored
    * upstream inlined, so no read reaches a table a build would write.
    */
   readSQL: string;
   columns: readonly PredictedColumn[];
   collations: TableCollations;
   /** What a bind's read would observe of the table. */
   observed: ObservedColumns;
   /** How the columns were predicted. */
   method: PredictionMethod;
   /** Each string column's live collation, when the build SQL's were read. */
   liveCollations?: ReadonlyMap<string, Collation>;
   /**
    * BigQuery: each string column's collation as a build's contract would
    * record it, from a dry run; a column absent is unknown.
    */
   recordedCollations?: ReadonlyMap<string, string>;
   /** The key checks a build would record, predicted. */
   keys: readonly PredictedKey[];
   /** What simulation states of the table, each with its basis. */
   facts: readonly MaterializationFact[];
   contract: ColumnContract;
   /** The manifest entry a commit would write. */
   entry: ManifestEntry;
}

/** What a simulated build of a package predicts. */
export interface SimulatedBuild {
   /** The simulated build's time, every entry's `builtAt` and `dataAsOf`. */
   builtAt: string;
   /** Each predicted table, by content address. */
   tables: ReadonlyMap<string, SimulatedTable>;
   /** The manifest entries a commit would write, by content address. */
   entries: Record<string, ManifestEntry>;
   /** The reads it could not make, for the caller to log. */
   notes: readonly SimulationNote[];
   /** What its warehouse reads came to, for the caller to count. */
   reads: ReadBudget["tally"];
}

/** What a simulated build read of one table, kept until an explicit reload. */
interface CachedRead {
   /** The SQL the read was of: a changed build SQL reads again. */
   sql: string;
   fields: readonly unknown[] | undefined;
   live: ReadonlyMap<string, Collation> | undefined;
   /** A database table's: each string column's collation identity. */
   identities?: ReadonlyMap<string, string | null>;
   /**
    * BigQuery: each string column's collation as a build's contract records
    * it, from a dry run of the build SQL; a column absent is unknown.
    */
   recorded?: ReadonlyMap<string, string>;
   /** Each column's native type, as the warehouse types the output. */
   natives?: ReadonlyMap<string, string>;
}

/**
 * The metadata a simulated build read, by table address, so a save reads
 * only its new tables; an explicit reload clears it, which is when a
 * warehouse schema or permission change is seen, as it is for models.
 */
export class SimulationCache {
   private readonly reads = new Map<string, CachedRead>();
   /** Values other simulation reads keep by address (the key counts). */
   private readonly values = new Map<string, unknown>();

   read(address: string, sql: string): CachedRead | undefined {
      const read = this.reads.get(address);
      return read && read.sql === sql ? read : undefined;
   }

   keep(address: string, read: CachedRead): void {
      this.reads.set(address, read);
   }

   /**
    * A value kept under `key`, made by `make` when it is not kept yet; one
    * `keep` refuses (a read that failed, or never started) is made again
    * next time.
    */
   async memo<T>(
      key: string,
      make: () => Promise<T>,
      keep: (value: T) => boolean = () => true,
   ): Promise<T> {
      if (this.values.has(key)) return this.values.get(key) as T;
      const value = await make();
      if (keep(value)) this.values.set(key, value);
      return value;
   }

   clear(): void {
      this.reads.clear();
      this.values.clear();
   }

   /** Forget what was read of a table no longer in the plan. */
   retain(addresses: ReadonlySet<string>): void {
      for (const address of [...this.reads.keys()]) {
         if (!addresses.has(address)) this.reads.delete(address);
      }
      for (const key of [...this.values.keys()]) {
         const [kind, address] = key.split("\u0000");
         if ((kind === "key" || kind === "inline") && !addresses.has(address)) {
            this.values.delete(key);
         }
      }
   }
}

/** What {@link simulateBuild} reads. */
interface SimulateBuildRequest {
   /** The package as loaded: its plan is compiled from it, as a run compiles it. */
   pkg: PackageToRun;
   environmentName: string;
   packageName: string;
   packagePath: string;
   cache: SimulationCache;
   /** The simulated build's time; now when absent. */
   now?: Date;
}

/** One instruction's table in the compiled plan. */
interface PlannedInstruction {
   address: string;
   sourceID: string;
   source: PersistSource;
   physicalTableName: string;
   materializedTableId: string;
}

/**
 * The tables an auto-run would build, each with its compiled source: the
 * instructions the run derives with no prior run to carry from, in the order
 * the run's stored builder walks them (`sourcesInDependencyOrder`), each
 * table at the first source that routes to it, as the run builds it there
 * and skips every other route.
 */
function plannedInstructions(
   runPlan: RunPlan,
   request: SimulateBuildRequest,
): PlannedInstruction[] {
   const { instructions } = deriveSelfInstructions(
      runPlan,
      undefined,
      {},
      undefined,
      {
         environmentName: request.environmentName,
         packageName: request.packageName,
         packagePath: request.packagePath,
      },
      { forceRefresh: true },
   );
   const byAddress = new Map(instructions.map((i) => [i.sourceEntityId, i]));
   return sourcesInDependencyOrder(runPlan.builds).flatMap(({ sourceID }) => {
      const address = runPlan.addresses?.[sourceID];
      const table = runPlan.tables[sourceID];
      const instruction =
         typeof address === "string" ? byAddress.get(address) : undefined;
      if (!instruction || !table) return [];
      byAddress.delete(instruction.sourceEntityId);
      return [
         {
            address: instruction.sourceEntityId,
            sourceID,
            source: table.source,
            physicalTableName: instruction.physicalTableName,
            materializedTableId: instruction.materializedTableId,
         },
      ];
   });
}

/** The Malloy type each output column of `source` is declared as. */
function declaredTypes(source: PersistSource): Map<string, string> {
   const out = new Map<string, string>();
   try {
      for (const [name, type] of outputColumnsOf(source)) {
         if (name && type) out.set(name, type);
      }
   } catch {
      // A source whose output cannot be read declares nothing.
   }
   return out;
}

/** The build source's declared output fields: the fallback when the warehouse does not describe its SQL. */
function declaredFields(source: PersistSource): readonly unknown[] {
   try {
      const def = exploreOf(source).structDef as { fields?: unknown[] };
      return (def.fields ?? []).filter((f) => {
         const x = f as Record<string, unknown>;
         return (
            x !== null &&
            typeof x === "object" &&
            !("e" in x) &&
            x.type !== "turtle" &&
            (!("join" in x) || x.type === "array" || x.type === "record")
         );
      });
   } catch {
      return [];
   }
}

/**
 * The build SQL's output as the warehouse describes it, without running it
 * or creating anything. Only on a connector known to
 * (`describesWithoutRunning`: DuckDB's `DESCRIBE`, Postgres's `LIMIT 0`,
 * BigQuery's dry run); elsewhere a describe may run the statement
 * (MySQL's `CREATE TEMPORARY TABLE … AS`) or create an object (a Snowflake
 * or Databricks temporary view), so it is not asked, and the columns are
 * predicted from the declared output. Throws a failed describe, for the
 * caller to note.
 */
async function describedFields(
   connection: MalloyConnection,
   connectionName: string,
   sql: string,
): Promise<readonly unknown[] | undefined> {
   if (!capabilitiesOf(connection.dialectName).describesWithoutRunning) {
      return undefined;
   }
   const read = await readSqlSchema(
      connection,
      { connection: connectionName, selectStr: sql },
      { refreshTimestamp: nextRefreshTimestamp() },
   );
   if ("error" in read && read.error) throw new Error(String(read.error));
   const fields = (read as { structDef?: { fields?: unknown[] } }).structDef
      ?.fields;
   return fields && fields.length > 0 ? fields : undefined;
}

/**
 * The SQL a table's build would run, rendered strictly over
 * `databaseEntries`, the database tables predicted built before it, as a run
 * renders over the tables it built so far, so an upstream it reads that is
 * not among them is a strict miss; or, with none, permissively, for the SQL
 * its reads are made over (every stored upstream inlined, so no read
 * reaches a table the simulation never creates, nor an earlier local run's
 * at the same name).
 */
function renderedSQL(
   planned: PlannedInstruction,
   databaseEntries: Record<string, { tableName: string }> | undefined,
   compilerKeys: Record<string, string> | undefined,
   runPlan: RunPlan,
): string {
   const manifest = underCompilerKeys(
      { entries: databaseEntries ?? {}, strict: databaseEntries !== undefined },
      compilerKeys,
   );
   // The build compiles what the run's does: over its upstreams' tables
   // when the plan builds it so.
   const over = databaseEntries && overStoredSource(runPlan, planned.sourceID);
   return over
      ? buildSQLOf(over, manifest)
      : buildSQLOf(
           planned.source,
           manifest,
           runPlan.tables[planned.sourceID]?.target,
        );
}

/** The note of a collation read that answered not every string column. */
const COLLATIONS_UNREAD = "collations_unread";

/** Whether a collation read judged every one of `strings`. */
function answersEvery(
   live: ReadonlyMap<string, Collation>,
   strings: readonly string[],
): boolean {
   return strings.every((name) => live.has(name));
}

/** A read's names: the string columns, and every column, of `fields`. */
function columnNames(fields: readonly unknown[]): {
   all: string[];
   strings: string[];
} {
   const all: string[] = [];
   const strings: string[] = [];
   for (const f of fields) {
      const x = f as { name?: unknown; as?: unknown; type?: unknown };
      const name = x.as ?? x.name;
      if (typeof name !== "string") continue;
      all.push(name);
      if (x.type === "string") strings.push(name);
   }
   return { all, strings };
}

/**
 * One bounded read of a table's metadata: its answer, or undefined when it
 * failed or ran out of time, noted. `retry` is set when the read is worth
 * asking again on the next save: it failed, or the budget was spent before
 * it started. A read that started and ran out of time does not set it: the
 * same read would run out again, so it stays unread until a reload.
 */
async function noted<T>(
   budget: ReadBudget,
   note: () => (code: string) => void,
   read: (signal: AbortSignal) => Promise<T>,
   retry: { any: boolean },
): Promise<T | undefined> {
   try {
      const bounded = await budget.run(read);
      if ("timedOut" in bounded) {
         if (!bounded.started) retry.any = true;
         note()(TIMED_OUT);
         return undefined;
      }
      return bounded.value;
   } catch (err) {
      retry.any = true;
      note()(errorCodeOf(err));
      return undefined;
   }
}

/**
 * One run's BigQuery reads, by key, shared by every table the run simulates
 * so a canary dry run, a dataset's catalog and a destination dataset are
 * each read once per run. Never kept between runs: a read that failed stays
 * failed in the map, and the next save asks again.
 */
type RunReads = Map<string, Promise<unknown>>;

/**
 * BigQuery: the collation each of `columns` of `sql` would hold in the table
 * a build writes at `tableName`, named as a build's contract records it
 * (`binary`, or `bigquery:<name>`), read without running `sql`, from one dry
 * run of it. It is the query-time check's own read
 * (`BigQueryCatalog.resultCollations`): a `CREATE TABLE AS` keeps each
 * column's collation, which the dry run's result schema names. A column
 * reads `binary` only when the result schema names no collation for it,
 * every table the dry run references lists no collated column in its
 * dataset's catalog, and the destination dataset sets no default collation
 * (which a column created with none takes). A column left unproved is
 * absent, which the caller reads as unknown, never as binary.
 *
 * Throws when a read a later save may answer failed: the dry run itself (a
 * rate limit, the network, a refused job), a referenced dataset's catalog,
 * or the destination dataset's metadata. The caller notes it and reads
 * again. A `publisher` proxy runs no dry run here (the host holds the
 * warehouse connection), so every column is absent.
 */
export async function dryRunCollations(args: {
   connection: MalloyConnection;
   sql: string;
   columns: readonly string[];
   /** The table a build writes, unquoted: its container is the destination dataset. */
   tableName: string;
   reads: RunReads;
}): Promise<Map<string, string>> {
   const { connection, columns, reads } = args;
   const config = connectionConfigOf(connection) as
      | { type?: unknown }
      | undefined;
   if (columns.length === 0 || config?.type === PUBLISHER.type) {
      return new Map();
   }
   const read = await new BigQueryCatalog(
      reads,
      catalogIO(connection),
      connection.name,
   ).resultCollations(
      args.sql,
      columns.map((c) => [c]),
   );
   if (read.gap === "dry_run_failed") {
      throw new Error("the build SQL's dry run failed");
   }
   if (read.gap === "referenced_table_unread") {
      throw new Error("a dataset the build SQL reads could not be read");
   }
   const out = new Map(
      columns.flatMap((c) => {
         const identity = read.identities.get(columnKey([c]));
         return identity === undefined ? [] : [[c, identity] as const];
      }),
   );
   const binary = [...out].filter(([, id]) => id === BINARY_COLLATION);
   if (
      binary.length > 0 &&
      !(await createsBinaryStrings(connection, args.tableName, reads))
   ) {
      for (const [c] of binary) out.delete(c);
   }
   return out;
}

/**
 * Whether a string column a build creates with no collation at `tableName`
 * is byte-wise: its dataset was read and sets no default collation. Read
 * once per run and dataset. False for a name with no dataset, and for a
 * dataset not found or not read; throws when the read fails.
 */
async function createsBinaryStrings(
   connection: MalloyConnection,
   tableName: string,
   reads: RunReads,
): Promise<boolean> {
   const container = containerOfTableName(tableName);
   if (container === undefined) return false;
   const key = JSON.stringify([connection.name, "destination", container]);
   let reading = reads.get(key) as Promise<TargetContainerReading> | undefined;
   if (!reading) {
      reading = readTargetContainer(connection, container);
      reading.catch(() => undefined);
      reads.set(key, reading);
   }
   const found = await reading;
   return "found" in found && found.defaultCollation === undefined;
}

/** What one table's metadata reads found, from the cache or read now. */
async function tableReads(
   planned: PlannedInstruction,
   readSQL: string,
   connection: MalloyConnection | undefined,
   context: {
      cache: SimulationCache;
      note: (note: SimulationNote) => void;
      budget: ReadBudget;
      bigqueryReads: RunReads;
   },
): Promise<CachedRead> {
   const cached = context.cache.read(planned.address, readSQL);
   if (cached) return cached;
   const noteOf = (step: SimulationNote["step"]) => () => (code: string) =>
      context.note({ step, sourceName: planned.source.name, code });
   let fields: readonly unknown[] | undefined;
   let natives: ReadonlyMap<string, string> | undefined;
   let live: ReadonlyMap<string, Collation> | undefined;
   let identities: ReadonlyMap<string, string | null> | undefined;
   let recorded: ReadonlyMap<string, string> | undefined;
   // A read that failed, or never started because the budget was spent, is
   // not kept: a later save reads it again, so each save makes progress
   // through a large package. One that started and ran out of time is kept
   // unread until a reload: asking again would issue the same slow read on
   // every save (and, where the driver ignores the abort, stack them).
   const retry = { any: false };
   if (connection) {
      const name = planned.source.connectionName;
      // A describe is one catalog statement, a collation read one `WHERE
      // false` statement; Malloy's describe takes no signal, so a describe
      // past its time is abandoned, never waited on.
      fields = await noted(
         context.budget,
         noteOf("describe"),
         () => describedFields(connection, name, readSQL),
         retry,
      );
      const names = columnNames(fields ?? declaredFields(planned.source));
      if (fields) {
         natives = await noted(
            context.budget,
            noteOf("describe"),
            (signal) =>
               describedNativeTypes(connection, readSQL, names.all, signal),
            retry,
         );
      }
      if (readsCollationsPerDataset(connection.dialectName)) {
         recorded = await noted(
            context.budget,
            noteOf("collations"),
            () =>
               dryRunCollations({
                  connection,
                  sql: readSQL,
                  columns: names.strings,
                  tableName: planned.physicalTableName,
                  reads: context.bigqueryReads,
               }),
            retry,
         );
         // Every string is judged, the ones the dry run left unproved (or
         // the whole read, when it failed and is asked again next save)
         // unknown. Never unread: a BigQuery string recorded with no
         // collation would read as byte-wise.
         live = new Map(
            names.strings.map((c) => [
               c,
               recorded?.get(c) === BINARY_COLLATION ? "binary" : "unknown",
            ]),
         );
      } else {
         identities = await noted(
            context.budget,
            noteOf("collations"),
            (signal) =>
               builtCollationIdentities(
                  connection,
                  readSQL,
                  names.strings,
                  signal,
               ),
            retry,
         );
         live = await noted(
            context.budget,
            noteOf("collations"),
            () => liveCollationsOf(connection, readSQL)(names.strings),
            retry,
         );
         // A collation read that fails answers no column rather than
         // throwing (`liveCollationsOf`): a string it left out was not read,
         // so the read failed and is asked again next save.
         if (live && !answersEvery(live, names.strings)) {
            retry.any = true;
            noteOf("collations")()(COLLATIONS_UNREAD);
         }
      }
   }
   const read: CachedRead = {
      sql: readSQL,
      fields,
      live,
      ...(natives ? { natives } : {}),
      ...(identities ? { identities } : {}),
      ...(recorded ? { recorded } : {}),
   };
   if (!retry.any) context.cache.keep(planned.address, read);
   return read;
}

/** One table's prediction, entry included. Exported for its spec. */
export async function simulateTable(
   planned: PlannedInstruction,
   context: {
      runPlan: RunPlan;
      sql: string;
      readSQL: string;
      builtAt: string;
      cache: SimulationCache;
      origin: ManifestEntry["origin"] | undefined;
      packagePath: string;
      note: (note: SimulationNote) => void;
      budget: ReadBudget;
      bigqueryReads: RunReads;
   },
): Promise<SimulatedTable> {
   const { runPlan, sql, builtAt } = context;
   const source = planned.source;
   const connection = runPlan.connections.get(source.connectionName);
   const dialect = connection?.dialectName ?? source.dialect.name;
   const reads = await tableReads(
      planned,
      context.readSQL,
      connection,
      context,
   );
   const upstreamTypes = upstreamTypesOf(
      runPlan.tables[planned.sourceID]?.columnOrigins,
      runPlan.upstreamSchemas,
   );
   // Described, but the native types that keep a decimal or a float4 did
   // not read: the types are Malloy's guesses, said as `declared`.
   const typesGuessed =
      reads.fields !== undefined &&
      readsDescribedNativeTypes(dialect) &&
      reads.natives === undefined;
   const method: PredictionMethod =
      reads.fields && !typesGuessed ? "described" : "declared";
   const columns = predictStoredColumns({
      dialect,
      fields: reads.fields ?? declaredFields(source),
      declared: declaredTypes(source),
      natives: {
         ...(reads.natives ? { described: reads.natives } : {}),
         ...(upstreamTypes ? { upstream: upstreamTypes } : {}),
      },
   });
   // A database table's strings, on an engine whose collations are read,
   // whose read did not answer: unread, never a read `none`.
   const collationsUnread =
      dialectReadsCollations(dialect) === true &&
      (capabilitiesOf(dialect).stringCollation === "column"
         ? reads.identities === undefined
         : reads.live === undefined ||
           !answersEvery(
              reads.live,
              columns.filter((c) => c.isString).map((c) => c.name),
           ));
   const collations = predictedCollations({
      columns,
      ...(reads.live && !collationsUnread ? { live: reads.live } : {}),
      ...(reads.identities ? { identities: reads.identities } : {}),
      ...(reads.recorded ? { recorded: reads.recorded } : {}),
   });
   const base = {
      address: planned.address,
      sourceID: planned.sourceID,
      sourceName: source.name,
      connectionName: source.connectionName,
      dialect,
      physicalTableName: planned.physicalTableName,
      buildSQL: sql,
      readSQL: context.readSQL,
      columns,
      collations,
      observed: predictedObservedColumns({
         sourceDialect: dialect,
         columns,
         collations,
      }),
      method,
      ...(reads.live ? { liveCollations: reads.live } : {}),
      ...(reads.recorded ? { recordedCollations: reads.recorded } : {}),
   };
   const keys = await predictKeys(base, runPlan, context);
   const facts = await simulationFacts(base, source, keys, context);
   const contract = simulatedContract({
      sourceDialect: dialect,
      columns,
      collations,
      ...(collationsUnread
         ? {
              collationsUnread: new Set(
                 columns.filter((c) => c.isString).map((c) => c.name),
              ),
           }
         : {}),
      ...(typesGuessed
         ? {
              typesGuessed: new Set(
                 columns
                    .filter((c) => !upstreamTypes?.has(c.name))
                    .map((c) => c.name),
              ),
           }
         : {}),
      keys: Object.fromEntries(
         keys.flatMap((k) => (k.check ? [[k.contractKey, k.check]] : [])),
      ),
      producer: SERVER_VERSION,
   });
   const schema = columns.map((c) => ({ name: c.name, type: c.type }));
   const entry: ManifestEntry = {
      sourceEntityId: planned.address,
      sourceName: source.name,
      ...(context.origin ? { origin: context.origin } : {}),
      materializedTableId: planned.materializedTableId,
      physicalTableName: planned.physicalTableName,
      connectionName: source.connectionName,
      realization: "COPY",
      schema,
      nativeSchema: columns.map((c) => ({ name: c.name, type: c.nativeType })),
      rowCount: null,
      buildDurationMs: null,
      queryCostBytes: null,
      contract,
      builtAt,
      // As a run stamps it (`stampDataAsOf`): its start, or the oldest
      // `dataAsOf` of a stored table it read. A simulated build carries no
      // table forward, so every upstream's is this same instant.
      dataAsOf: builtAt,
      builtAddress: planned.address,
      addressScheme: STORED_ADDRESS_SCHEME,
      mode: "simulated",
   };
   return { ...base, keys, facts, contract, entry };
}

/**
 * Why a run would refuse to build `planned` before it renders, in the run's
 * order: a pair table it builds over does not record its leaf key check
 * passed ({@link pairLeafReliance}, as the upstream's predicted contract
 * says), or one of its inlined join_ones fails the run's own check
 * ({@link predictInlineRefusal}). Undefined when the run would build it.
 */
async function refusedBeforeRender(
   planned: PlannedInstruction,
   runPlan: RunPlan,
   entries: Readonly<Record<string, ManifestEntry>>,
   context: Parameters<typeof predictInlineRefusal>[3],
): Promise<SimulationNote | undefined> {
   const sourceName = planned.source.name;
   for (const upstream of pairLeafReliance(runPlan.tables, planned.sourceID)) {
      const address =
         upstream.sourceID === undefined
            ? undefined
            : runPlan.addresses?.[upstream.sourceID];
      const entry = typeof address === "string" ? entries[address] : undefined;
      if (
         pairLeafRefusal(sourceName, upstream.name, upstream.leafKeys, entry)
      ) {
         return {
            step: "pair_leaf",
            sourceName,
            code: "schema_incompatible",
            upstreamName: upstream.name,
         };
      }
   }
   const inline = await predictInlineRefusal(
      { address: planned.address, sourceID: planned.sourceID, sourceName },
      planned.source.connectionName,
      runPlan,
      context,
   );
   return inline && { step: "inline_join", sourceName, code: inline.code };
}

/**
 * Simulate `request.pkg`'s build: every table an auto-run would build, with
 * its build SQL, address, physical name, predicted columns, predicted key
 * checks, facts, contract and manifest entry.
 *
 * Records no metric ({@link withoutMetrics}), but for the models it compiles
 * (`publisher_model_compiles_total`), whose CPU is spent: its plan, renders
 * and reads reach code a run counts (an eligibility refusal, a key check, a
 * contract capture), and a simulated table is never built.
 */
export function simulateBuild(
   request: SimulateBuildRequest,
): Promise<SimulatedBuild> {
   return withoutMetrics(() => simulateBuildUnmetered(request));
}

/** {@link simulateBuild}'s work. */
async function simulateBuildUnmetered(
   request: SimulateBuildRequest,
): Promise<SimulatedBuild> {
   const builtAt = (request.now ?? new Date()).toISOString();
   const { runPlan, packagePlan } = await planForRun(
      request.pkg,
      undefined,
      request.packageName,
      { asLoaded: true },
   );
   const planned = plannedInstructions(runPlan, request);
   const tables = new Map<string, SimulatedTable>();
   const entries: Record<string, ManifestEntry> = {};
   // The database tables predicted built so far, under the names their
   // builds write: a downstream's build reads each from its table, and one
   // it reads that is not here fails its strict render, as in a run.
   const databaseEntries: Record<string, { tableName: string }> = {};
   const notes: SimulationNote[] = [];
   const note = (n: SimulationNote) => notes.push(n);
   const budget = new ReadBudget(READ_BUDGET_MS, READ_TIMEOUT_MS);
   const bigqueryReads: RunReads = new Map();
   for (const p of planned) {
      const refused = await refusedBeforeRender(p, runPlan, entries, {
         cache: request.cache,
         note,
         budget,
      });
      if (refused) {
         note(refused);
         continue;
      }
      let sql: string;
      let readSQL: string;
      try {
         sql = renderedSQL(
            p,
            databaseEntries,
            packagePlan.compilerKeys,
            runPlan,
         );
         readSQL = renderedSQL(p, undefined, packagePlan.compilerKeys, runPlan);
      } catch (err) {
         // A table whose build would not render is not simulated: its
         // source answers live, as an unbuilt one does. A strict miss is
         // an upstream the run would not have built before it.
         const missed = strictMissSourceId(err);
         note(
            missed
               ? {
                    step: "upstream_not_built",
                    sourceName: p.source.name,
                    code: "chained_upstream_missing",
                    upstreamName: nameOfSourceID(runPlan, missed.sourceID),
                 }
               : {
                    step: "render",
                    sourceName: p.source.name,
                    code: errorCodeOf(err),
                 },
         );
         continue;
      }
      const origin = packagePlan.plan?.sources?.[p.sourceID]?.origin as
         | ManifestEntry["origin"]
         | undefined;
      const table = await simulateTable(p, {
         runPlan,
         sql,
         readSQL,
         builtAt,
         cache: request.cache,
         origin,
         packagePath: request.packagePath,
         note,
         budget,
         bigqueryReads,
      });
      tables.set(p.address, table);
      entries[p.address] = table.entry;
      databaseEntries[p.address] = {
         tableName: TablePath.renderManifest(
            p.physicalTableName,
            table.dialect,
         ),
      };
   }
   request.cache.retain(new Set(planned.map((p) => p.address)));
   return { builtAt, tables, entries, notes, reads: { ...budget.tally } };
}

/** A source's name, as a note gives it: the plan's, else its sourceID's. */
function nameOfSourceID(
   runPlan: RunPlan,
   sourceID: string | undefined,
): string | undefined {
   if (sourceID === undefined) return undefined;
   return (
      runPlan.tables[sourceID]?.source.name ??
      parseSourceID(sourceID)?.name ??
      sourceID
   );
}
