// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Simulated materialization's build: a package's run taken up to execution,
 * every artifact a build emits made except the data. The package's plan is
 * compiled as a run compiles it, its instructions derived as an auto-run
 * derives them (the real addresses and physical names), and each table's
 * build SQL rendered over the database tables the run would build before it.
 * Its columns are predicted from the build's stored-type rules over the
 * build SQL's output as the warehouse describes it, never run
 * (`simulated_columns.ts`); its strings' collations are read off that SQL
 * the way a build's contract capture reads them (`WHERE false`); its
 * contract is the real contract writer's over those predictions. Each
 * table's manifest entry is the one a commit would write, with
 * `mode: simulated` and `builtAt` set to the simulated build's time.
 *
 * Nothing is written: no table, ledger row, run record or manifest commit.
 * The reads it makes are the metadata reads a bind and a build's contract
 * capture make, on the author's own connections, cached by table address
 * until an explicit reload ({@link SimulationCache}).
 */

import type {
   Connection as MalloyConnection,
   PersistSource,
} from "@malloydata/malloy";
import type { components } from "../../api";
import { errorCodeOf } from "../../error_code";
import { withoutMetrics } from "../../telemetry";
import { SERVER_VERSION } from "../../version";
import { exploreOf, outputColumnsOf } from "../governance/ir/compiled_model";
import { quoteTablePath } from "../quoting";
import type {
   BigQueryBuildUnread,
   Collation,
   TableCollations,
} from "./domain/collation";
import { bigqueryReadOf } from "./run/source_build";
import { bigqueryBuildCompareBinary } from "./serve/collation/bigquery_build";
import {
   type ColumnContract,
   dialectReadsCollations,
   parseContract,
} from "./domain/column_contract";
import { underCompilerKeys } from "./domain/binding";
import type { ManifestEntry, ObservedColumns } from "./domain/types";
import { instructionTier } from "./domain/placement";
import { upstreamTypesOf } from "./domain/upstream_schemas";
import { edgesBySourceID } from "./domain/compiled_build_plan";
import type { Tier } from "./domain/vocabulary";
import {
   builtCollationIdentities,
   describedNativeTypes,
   liveCollationsOf,
} from "./run/column_contract_capture";
import { capabilitiesOf } from "./domain/dialect";
import { readsDescribedNativeTypes } from "./run/warehouse_sql";
import {
   buildReadsTable,
   buildSQLOf,
   compileRunPlan,
   projectToStoredColumns,
   type RunPlan,
} from "./run/run_plan";
import { deriveSelfInstructions } from "./run/run_instructions";
import { pairLeafRefusal } from "./run/pair_leaf_gate";
import { pairLeafContractKeys } from "./domain/table_plans";
import {
   predictedCollations,
   predictedObservedColumns,
   predictStoredColumns,
   type PredictedColumn,
   type PredictionMethod,
   simulatedContract,
} from "./simulated_columns";
import { persistSourceQueryTimezone } from "./stored_column_types";
import {
   predictKeys,
   type PredictedKey,
   ReadBudget,
   simulationFacts,
   type SimulationNote,
   TIMED_OUT,
   HOST_COLLATIONS,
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
   tier: Tier;
   /** The source's warehouse connection. */
   connectionName: string;
   /** The source's warehouse dialect. */
   dialect: string;
   /** The storage destination, on the storage tier. */
   destinationName?: string;
   physicalTableName: string;
   /** What a build would run: the CTAS's SELECT, or the destination's read. */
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
   /** The simulated build's time, every entry's `builtAt`. */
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
         if (kind === "key" && !addresses.has(address)) this.values.delete(key);
      }
   }
}

/**
 * Why a storage destination cannot hold its tables locally
 * ({@link SimulateBuildRequest.destinationAbsence}); undefined when it can:
 * no destination of that name is declared (`not_declared`), it is declared
 * as a `publisher` proxy to another server's destination, which nothing
 * here builds into (`proxy`), or its catalog does not exist yet
 * (`catalog_missing`).
 */
export type DestinationAbsence = (
   destinationName: string,
) => Promise<"not_declared" | "proxy" | "catalog_missing" | undefined>;

/**
 * The fact a table whose destination cannot hold it locally carries. A
 * source on a proxy the plan plans as the host names a destination the host
 * declares, so whether it serves there is not knowable here. A source on a
 * connection of this server names a destination this server should declare:
 * an undeclared one is a configuration error knowable here, which the
 * fact says how to fix.
 */
export function destinationFact(
   destinationName: string,
   absence: "not_declared" | "proxy" | "catalog_missing",
   sourceProxied: boolean,
): MaterializationFact {
   const answeredLive =
      "so the served copy cannot re-root onto this table and its queries are reported answered live";
   if (absence === "catalog_missing") {
      return {
         fact: "destination",
         value: `no catalog of storage destination "${destinationName}" exists locally, ${answeredLive}; against a destination whose catalog exists, it may serve`,
         basis: "not_knowable_locally",
      };
   }
   const where =
      absence === "proxy"
         ? `storage destination "${destinationName}" is a proxy to another server's destination, which nothing on this server builds into`
         : `storage destination "${destinationName}" is not declared on this server`;
   if (sourceProxied) {
      return {
         fact: "destination",
         value: `${where}, ${answeredLive}; it is the host's, and against the host's destination it may serve`,
         basis: "not_knowable_locally",
      };
   }
   return {
      fact: "destination",
      value:
         absence === "proxy"
            ? `${where}, ${answeredLive}. The source's connection is this server's, so no host builds it either: name a storage destination this server declares.`
            : `${where}, ${answeredLive}. Configure a storage destination named "${destinationName}" on the environment, or fix the name.`,
      basis: "exact",
   };
}

/** What {@link simulateBuild} reads. */
interface SimulateBuildRequest {
   /** The package as loaded: its plan is compiled from it, as a run compiles it. */
   pkg: Parameters<typeof compileRunPlan>[0];
   environmentName: string;
   packageName: string;
   packagePath: string;
   cache: SimulationCache;
   /**
    * Why a storage destination cannot hold its tables locally, if it
    * cannot ({@link DestinationAbsence}). Its tables cannot be re-rooted onto
    * and are answered live: such a table says so in a fact
    * ({@link destinationFact}).
    */
   destinationAbsence?: DestinationAbsence;
   /** The simulated build's time; now when absent. */
   now?: Date;
}

/** One instruction's table in the compiled plan. */
interface PlannedInstruction {
   address: string;
   sourceID: string;
   source: PersistSource;
   tier: Tier;
   destinationName?: string;
   physicalTableName: string;
   materializedTableId: string;
}

/**
 * The tables an auto-run would build, each with its compiled source: the
 * instructions the run derives with no prior run to carry from.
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
   const sourceIDOf = new Map<string, string>();
   for (const [sourceID, address] of Object.entries(runPlan.addresses ?? {})) {
      if (typeof address === "string" && runPlan.tables[sourceID]) {
         if (!sourceIDOf.has(address)) sourceIDOf.set(address, sourceID);
      }
   }
   return instructions.flatMap((instruction) => {
      const sourceID = sourceIDOf.get(instruction.sourceEntityId);
      const table = sourceID ? runPlan.tables[sourceID] : undefined;
      if (!sourceID || !table) return [];
      return [
         {
            address: instruction.sourceEntityId,
            sourceID,
            source: table.source,
            tier: instructionTier(instruction),
            ...(instruction.destination
               ? { destinationName: instruction.destination }
               : {}),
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
   const read = await connection.fetchSchemaForSQLStruct(
      { connection: connectionName, selectStr: sql },
      { refreshTimestamp: Date.now() },
   );
   if ("error" in read && read.error) throw new Error(String(read.error));
   const fields = (read as { structDef?: { fields?: unknown[] } }).structDef
      ?.fields;
   return fields && fields.length > 0 ? fields : undefined;
}

/**
 * The SQL each table's build would run, over `databaseEntries`: the database
 * tables the run builds before it, or none, for the SQL its reads are made
 * over (every stored upstream inlined, so no read reaches a table the
 * simulation never creates, nor an earlier local run's at the same name).
 */
function renderedSQL(
   planned: PlannedInstruction,
   databaseEntries: Record<string, { tableName: string }>,
   compilerKeys: Record<string, string> | undefined,
   runPlan: RunPlan,
): string {
   // A warehouse SQL reads no `storage=` table: a storage upstream is
   // inlined, as a run's warehouse render inlines it.
   const manifest = underCompilerKeys(
      { entries: databaseEntries, strict: false },
      compilerKeys,
   );
   const buildSQL = buildSQLOf(
      planned.source,
      manifest,
      runPlan.tables[planned.sourceID]?.target,
   );
   return planned.tier === "storage"
      ? projectToStoredColumns(planned.source, buildSQL)
      : buildSQL;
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
 * How a simulated build judges a BigQuery table's strings: as a build does
 * ({@link bigqueryReadOf}), from the catalog of the tables it reads; on a
 * `publisher` proxy, from the host it forwards to ({@link HOST_COLLATIONS}),
 * whose own build would read its own catalog. `reads` is the simulation's,
 * shared by its tables, so a dataset several read is read once. A table
 * with no string column reads nothing: there is nothing to judge. `signal`
 * is the read budget's: a host read that outlives it is aborted, not left
 * open.
 */
export function simulatedBigQueryRead(
   connection: MalloyConnection,
   source: PersistSource,
   sql: string,
   tell: (unread: BigQueryBuildUnread) => void,
   reads: Map<string, Promise<unknown>>,
   signal?: AbortSignal,
): ReturnType<typeof bigqueryReadOf> {
   const host = HOST_COLLATIONS.proxies(connection)
      ? (path: string) =>
           HOST_COLLATIONS.tableCollations(connection, path, signal)
      : undefined;
   const read = bigqueryReadOf(
      (args) =>
         bigqueryBuildCompareBinary({
            ...args,
            reads,
            ...(host ? { host } : {}),
         }),
      connection,
      source,
      sql,
      tell,
   );
   return async (columns) => (columns.length === 0 ? new Map() : read(columns));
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
      /** The simulation's BigQuery catalog reads, shared by its tables. */
      bigqueryReads: Map<string, Promise<unknown>>;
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
      if (planned.tier === "database") {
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
      }
      live = await noted(
         context.budget,
         noteOf("collations"),
         (signal) =>
            liveCollationsOf(
               connection,
               readSQL,
               simulatedBigQueryRead(
                  connection,
                  planned.source,
                  readSQL,
                  (unread) => noteOf("collations")()(unread.reason),
                  context.bigqueryReads,
                  signal,
               ),
            )(names.strings),
         retry,
      );
      // A collation read that fails answers no column rather than throwing
      // (`liveCollationsOf`): a string it left out was not read, so the
      // read failed and is asked again next save.
      if (live && !answersEvery(live, names.strings)) {
         retry.any = true;
         noteOf("collations")()(COLLATIONS_UNREAD);
      }
   }
   const read: CachedRead = {
      sql: readSQL,
      fields,
      live,
      ...(natives ? { natives } : {}),
      ...(identities ? { identities } : {}),
   };
   if (!retry.any) context.cache.keep(planned.address, read);
   return read;
}

/** One table's prediction, entry included. */
async function simulateTable(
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
      bigqueryReads: Map<string, Promise<unknown>>;
      destinationAbsence?: DestinationAbsence;
      /** The contracts of the tables its build stacks on ({@link stackedOnContracts}). */
      stackedOn?: readonly (ColumnContract | undefined)[];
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
      tier: planned.tier,
      dialect,
      fields: reads.fields ?? declaredFields(source),
      declared: declaredTypes(source),
      queryTimezone: persistSourceQueryTimezone(source),
      natives: {
         ...(reads.natives ? { described: reads.natives } : {}),
         ...(upstreamTypes ? { upstream: upstreamTypes } : {}),
      },
   });
   // A database table's strings, on an engine whose collations are read,
   // whose read did not answer: unread, never a read `none`.
   const collationsUnread =
      planned.tier === "database" &&
      dialectReadsCollations(dialect) === true &&
      (capabilitiesOf(dialect).stringCollation === "column"
         ? reads.identities === undefined
         : reads.live === undefined ||
           !answersEvery(
              reads.live,
              columns.filter((c) => c.isString).map((c) => c.name),
           ));
   const collations = predictedCollations({
      tier: planned.tier,
      columns,
      ...(reads.live && !collationsUnread ? { live: reads.live } : {}),
      ...(reads.identities ? { identities: reads.identities } : {}),
   });
   const base = {
      address: planned.address,
      sourceID: planned.sourceID,
      sourceName: source.name,
      tier: planned.tier,
      connectionName: source.connectionName,
      dialect,
      ...(planned.destinationName
         ? { destinationName: planned.destinationName }
         : {}),
      physicalTableName: planned.physicalTableName,
      buildSQL: sql,
      readSQL: context.readSQL,
      columns,
      collations,
      observed: predictedObservedColumns({
         tier: planned.tier,
         sourceDialect: dialect,
         columns,
         collations,
      }),
      method,
      ...(reads.live ? { liveCollations: reads.live } : {}),
   };
   const keys = await predictKeys(base, runPlan, context);
   const facts = await simulationFacts(base, source, keys, context);
   const absence = planned.destinationName
      ? await context.destinationAbsence?.(planned.destinationName)
      : undefined;
   if (absence && planned.destinationName) {
      facts.push(
         destinationFact(
            planned.destinationName,
            absence,
            runPlan.proxiedConnections?.includes(source.connectionName) ===
               true,
         ),
      );
   }
   const contract = simulatedContract({
      tier: planned.tier,
      sourceDialect: dialect,
      columns,
      collations,
      ...(reads.live ? { live: reads.live } : {}),
      upstreamTypes,
      ...(context.stackedOn ? { stackedOn: context.stackedOn } : {}),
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
      ...(planned.destinationName
         ? { storageDestinationName: planned.destinationName }
         : {}),
      realization: "COPY",
      schema,
      ...(planned.tier === "database"
         ? {
              nativeSchema: columns.map((c) => ({
                 name: c.name,
                 type: c.nativeType,
              })),
           }
         : {}),
      rowCount: null,
      buildDurationMs: null,
      queryCostBytes: null,
      contract,
      builtAt,
      mode: "simulated",
   };
   return { ...base, keys, facts, contract, entry };
}

/**
 * Whether the build of the table planned at `sourceID` reads the table of
 * the upstream at `upstreamID`: the plan's own judgement
 * (`buildReadsTable`), a render with the upstream's table in its manifest.
 */
type BuildReads = (sourceID: string, upstreamID: string) => boolean;

/** {@link BuildReads} over `runPlan`, each answer rendered once. */
function buildReadsOf(runPlan: RunPlan): BuildReads {
   const answers = new Map<string, boolean>();
   return (sourceID, upstreamID) => {
      const key = `${sourceID}\u0000${upstreamID}`;
      let answer = answers.get(key);
      if (answer === undefined) {
         const table = runPlan.tables[sourceID];
         answer =
            table === undefined
               ? true
               : buildReadsTable(runPlan, table, upstreamID);
         answers.set(key, answer);
      }
      return answer;
   };
}

/** What judges one planned table against its upstreams. */
interface UpstreamRelation {
   runPlan: RunPlan;
   /** The plan's edges ({@link edgesBySourceID}). */
   edges: ReadonlyMap<string, readonly string[]>;
   /** Each table the run would build, by its sourceID. */
   plannedBySourceID: ReadonlyMap<string, PlannedInstruction>;
   reads: BuildReads;
}

/** The {@link UpstreamRelation} of a run's planned tables. */
export function upstreamRelationOf(
   planned: readonly PlannedInstruction[],
   runPlan: RunPlan,
   reads: BuildReads = buildReadsOf(runPlan),
): UpstreamRelation {
   return {
      runPlan,
      edges: edgesBySourceID(runPlan.builds),
      plannedBySourceID: new Map(planned.map((p) => [p.sourceID, p])),
      reads,
   };
}

/**
 * The contracts of the stored tables a `storage=` build stacks on in its
 * destination, as a run reads them in place of its source, or undefined
 * when it stacks on none: each `storage=` table in the same destination it
 * is compiled over ({@link storedUpstreamsOf}'s `direct`), and each along
 * its edges whose table its build reads. A table in the set that was not
 * simulated has no contract, so the contract writer keeps no upstream type
 * (`gateExactThrough`), as for a real build over a table with none.
 */
export function stackedOnContracts(
   planned: PlannedInstruction,
   relation: UpstreamRelation,
   entries: Readonly<Record<string, ManifestEntry>>,
): (ColumnContract | undefined)[] | undefined {
   if (planned.tier !== "storage") return undefined;
   const inDestination = (id: string) => {
      const upstream = relation.plannedBySourceID.get(id);
      return (
         upstream?.tier === "storage" &&
         upstream.destinationName === planned.destinationName
      );
   };
   const { direct, edges } = storedUpstreamsOf(planned, relation);
   const ids = new Set([...direct].filter(inDestination));
   for (const id of edges) {
      if (
         !ids.has(id) &&
         inDestination(id) &&
         relation.reads(planned.sourceID, id)
      ) {
         ids.add(id);
      }
   }
   if (ids.size === 0) return undefined;
   return [...ids].map((id) => {
      const address = relation.plannedBySourceID.get(id)?.address;
      return address === undefined
         ? undefined
         : parseContract(entries[address]?.contract);
   });
}

/**
 * The upstreams whose stored tables `planned`'s build reads, by sourceID, as
 * a run reads them, each refused when missing, never recomputed from raw.
 *
 * `direct`: the tables a build compiled over its upstreams reads
 * (`overStoredBase`, `storedInDestination`), an extension's parent
 * (`buildsOver`), and a rollup's base (`overStoredBase`, `storedBase`).
 *
 * `edges`: a `#@ persist` or `#(materialize)` table's edges in the plan,
 * each a stored read only when its build reads the upstream's table
 * ({@link BuildReads}, asked by the caller only of a missing upstream): an
 * edge may be a join only a read applies (declared in its `extend`), which
 * its build never reads, as the plan's own refusals judge it
 * (`refuseOverMissingUpstreams`). A database build renders strictly, so a
 * database upstream it reads must have its table, and a `storage=` build is
 * refused when a persisted upstream it reads (the ones it stacks on,
 * `buildDownstreamViaParents`) is not in its manifest. A database table's
 * edge to a `storage=` upstream is left out without a render: the plan
 * already refuses any database build that reads a `storage=` upstream's
 * table (`refuseAcrossPlacements`), so such an edge that survives to a run
 * is unread, and skipping it only saves asking.
 *
 * A persisted view's or a rollup's edges (`withReadEdges`) only order
 * the run: without an over-stored build, its SQL reads the warehouse.
 */
function storedUpstreamsOf(
   planned: PlannedInstruction,
   relation: UpstreamRelation,
): { direct: Set<string>; edges: string[] } {
   const table = relation.runPlan.tables[planned.sourceID];
   const direct = new Set<string>();
   const readsAlongEdges = table?.kind !== "view" && table?.kind !== "rollup";
   const edges = (
      readsAlongEdges ? (relation.edges.get(planned.sourceID) ?? []) : []
   ).filter(
      (id) =>
         id !== planned.sourceID &&
         !(
            planned.tier === "database" &&
            relation.plannedBySourceID.get(id)?.tier === "storage"
         ),
   );
   const over =
      table?.kind === "view" ||
      table?.kind === "persist" ||
      table?.kind === "rollup"
         ? table.overStoredBase
         : undefined;
   for (const id of over?.upstreamSourceIDs ?? []) direct.add(id);
   if (over?.rerootedSourceID) direct.add(over.rerootedSourceID);
   if (
      over &&
      table?.kind === "rollup" &&
      !over.rerootedSourceID &&
      !over.upstreamSourceIDs?.length &&
      table.rollup.baseSourceID
   ) {
      direct.add(table.rollup.baseSourceID);
   }
   const stored =
      table?.kind === "view" || table?.kind === "persist"
         ? table.storedInDestination
         : undefined;
   for (const u of stored?.upstreams ?? []) direct.add(u.sourceID);
   const parent = table?.materialize?.buildsOver;
   if (parent) direct.add(parent.sourceID);
   const base = table?.kind === "rollup" ? table.storedBase : undefined;
   if (base) direct.add(base.tableSourceID ?? base.baseSourceID);
   direct.delete(planned.sourceID);
   return { direct, edges };
}

/** One pair table a build relies on the leaf key checks of. */
interface PairReliance {
   sourceID: string;
   leafKeys: readonly string[];
   /**
    * Set for a stacked build's edge: relied on only when the build reads
    * the pair table's table ({@link BuildReads}).
    */
   alongEdge?: true;
}

/**
 * The pair tables a table's build reads with the join put back
 * (text/pair_reroot.ts), each with the leaf key checks the build relies on:
 * a database view or query over one (`overStoredBase`), a `storage=` one
 * over one in its destination (`storedInDestination`), an extension table
 * over a pair parent (`buildsOver.mode.pair`), and a `storage=` `#@ persist`
 * table built over its stored parents in its destination (the run's
 * `buildDownstreamViaParents`, whose `leafChecked` refuses a pair parent it
 * reads without the check passed): each pair table along its edges in the
 * same destination whose table its build reads.
 */
function pairLeafReliance(
   planned: PlannedInstruction,
   relation: UpstreamRelation,
): PairReliance[] {
   const table = relation.runPlan.tables[planned.sourceID];
   const out: PairReliance[] = [];
   const over = table?.kind === "view" ? table.overStoredBase : undefined;
   if (over?.pairLeafKeys && over.rerootedSourceID) {
      out.push({
         sourceID: over.rerootedSourceID,
         leafKeys: over.pairLeafKeys,
      });
   }
   const stored =
      table?.kind === "view" || table?.kind === "persist"
         ? table.storedInDestination
         : undefined;
   for (const u of stored?.upstreams ?? []) {
      if (u.pairLeafKeys) {
         out.push({ sourceID: u.sourceID, leafKeys: u.pairLeafKeys });
      }
   }
   const parent = table?.materialize?.buildsOver;
   if (parent?.mode.pair) {
      out.push({
         sourceID: parent.sourceID,
         leafKeys: parent.mode.pair.leafKeys,
      });
   }
   // Built over its stored parents: a `storage=` `#@ persist` table that
   // does not build from its own proven text, stacked on the tables its
   // edges read in its destination.
   if (
      table?.kind === "persist" &&
      planned.tier === "storage" &&
      planned.destinationName !== undefined &&
      !stored
   ) {
      for (const id of relation.edges.get(planned.sourceID) ?? []) {
         const upstream = relation.plannedBySourceID.get(id);
         const plan = relation.runPlan.tables[id]?.materialize;
         if (
            id === planned.sourceID ||
            upstream?.destinationName !== planned.destinationName ||
            !plan ||
            !(plan.pair || plan.pairBlocks)
         ) {
            continue;
         }
         out.push({
            sourceID: id,
            leafKeys: pairLeafContractKeys(plan),
            alongEdge: true,
         });
      }
   }
   return out;
}

/**
 * Each simulated table a run would refuse, taken out of `tables` and
 * `entries`, so its source is predicted answered live, as one a run refuses
 * is, never served. In run order, so a table over one taken out is judged
 * without it, and the drop cascades down the chain:
 *
 * - `upstream_not_built`: a stored upstream its build reads
 *   ({@link storedUpstreamsOf}) is a table the run would build that the
 *   simulation did not predict (its build would not render, or it was taken
 *   out here), which a run refuses as a missing upstream;
 * - `pair_leaf`: a pair table it builds over does not record its leaf key
 *   check passed (pair_leaf_gate.ts), as its predicted contract says.
 *
 * `reads` defaults to the plan's own judgement ({@link buildReadsOf}); a
 * spec over a hand-made plan, which has no source to render, passes its own.
 */
export function withoutRefusedBuilds(
   planned: readonly PlannedInstruction[],
   runPlan: RunPlan,
   tables: Map<string, SimulatedTable>,
   entries: Record<string, ManifestEntry>,
   note: (note: SimulationNote) => void,
   reads: BuildReads = buildReadsOf(runPlan),
): void {
   const relation = upstreamRelationOf(planned, runPlan, reads);
   const plannedAddresses = new Set(planned.map((p) => p.address));
   const addressOf = (sourceID: string) => {
      const address = runPlan.addresses?.[sourceID];
      return typeof address === "string" ? address : undefined;
   };
   const nameOf = (sourceID: string) =>
      runPlan.tables[sourceID]?.source.name ?? sourceID;
   const drop = (p: PlannedInstruction, n: SimulationNote) => {
      delete entries[p.address];
      tables.delete(p.address);
      note(n);
   };
   for (const p of planned) {
      if (!entries[p.address]) continue;
      const notBuilt = (id: string) => {
         const address = addressOf(id);
         return (
            address !== undefined &&
            address !== p.address &&
            plannedAddresses.has(address) &&
            !entries[address]
         );
      };
      const upstreams = storedUpstreamsOf(p, relation);
      // An edge is rendered only when its upstream is missing.
      const missing =
         [...upstreams.direct].find(notBuilt) ??
         upstreams.edges.find(
            (id) => notBuilt(id) && relation.reads(p.sourceID, id),
         );
      if (missing !== undefined) {
         drop(p, {
            step: "upstream_not_built",
            sourceName: p.source.name,
            code: "chained_upstream_missing",
            upstreamName: nameOf(missing),
         });
         continue;
      }
      const unchecked = pairLeafReliance(p, relation).find(
         ({ sourceID, leafKeys, alongEdge }) => {
            const address = addressOf(sourceID);
            const upstream = address ? entries[address] : undefined;
            return (
               pairLeafRefusal(p.source.name, sourceID, leafKeys, upstream) !==
                  undefined &&
               (!alongEdge || relation.reads(p.sourceID, sourceID))
            );
         },
      );
      if (unchecked !== undefined) {
         drop(p, {
            step: "pair_leaf",
            sourceName: p.source.name,
            code: "schema_incompatible",
            upstreamName: nameOf(unchecked.sourceID),
         });
      }
   }
}

/**
 * Simulate `request.pkg`'s build: every table an auto-run would build, with
 * its build SQL, address, physical name, predicted columns, predicted key
 * checks, facts, contract and manifest entry.
 *
 * Records no metric ({@link withoutMetrics}): its plan, renders and reads
 * reach code a run counts (an eligibility refusal, a key check, a contract
 * capture), and a simulated table is never built.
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
   const { runPlan, packagePlan } = await compileRunPlan(
      request.pkg,
      undefined,
      request.packageName,
   );
   const planned = plannedInstructions(runPlan, request);
   // Every database table the run builds, under the name its build writes:
   // a downstream's SQL reads each from its table, as a run in dependency
   // order reads it.
   const databaseEntries: Record<string, { tableName: string }> = {};
   for (const p of planned) {
      if (p.tier !== "database") continue;
      const dialect =
         runPlan.connections.get(p.source.connectionName)?.dialectName ??
         p.source.dialect.name;
      databaseEntries[p.address] = {
         tableName: quoteTablePath(p.physicalTableName, dialect),
      };
   }
   const tables = new Map<string, SimulatedTable>();
   const entries: Record<string, ManifestEntry> = {};
   const notes: SimulationNote[] = [];
   const note = (n: SimulationNote) => notes.push(n);
   const budget = new ReadBudget(READ_BUDGET_MS, READ_TIMEOUT_MS);
   const bigqueryReads = new Map<string, Promise<unknown>>();
   const relation = upstreamRelationOf(planned, runPlan);
   for (const p of planned) {
      let sql: string;
      let readSQL: string;
      try {
         sql = renderedSQL(
            p,
            databaseEntries,
            packagePlan.compilerKeys,
            runPlan,
         );
         readSQL = renderedSQL(p, {}, packagePlan.compilerKeys, runPlan);
      } catch (err) {
         // A table whose build would not render is not simulated: its
         // source answers live, as an unbuilt one does.
         note({
            step: "render",
            sourceName: p.source.name,
            code: errorCodeOf(err),
         });
         continue;
      }
      const origin = packagePlan.plan?.sources?.[p.sourceID]?.origin as
         | ManifestEntry["origin"]
         | undefined;
      const stackedOn = stackedOnContracts(p, relation, entries);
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
         ...(request.destinationAbsence
            ? { destinationAbsence: request.destinationAbsence }
            : {}),
         ...(stackedOn ? { stackedOn } : {}),
      });
      tables.set(p.address, table);
      entries[p.address] = table.entry;
   }
   withoutRefusedBuilds(
      planned,
      runPlan,
      tables,
      entries,
      note,
      relation.reads,
   );
   request.cache.retain(new Set(planned.map((p) => p.address)));
   return { builtAt, tables, entries, notes, reads: { ...budget.tally } };
}
