// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4, "the same result": the differential harness for materialization.
 *
 * A scenario is model files, seed SQL and queries. The runner compiles the
 * model, runs each persist source's real build SQL into a DuckDB schema named
 * after the destination, derives serve bindings through the real
 * `deriveServeBindings` / `planSourceIds` path, and runs every query twice:
 * live (no bindings) and served. A served run must report that a stored table
 * answered, so two runs are never equal only because the second fell back to
 * live. A query may also carry `truthSql`, an answer computed independently of
 * Malloy, because live itself can be wrong (malloydata/malloy#1762).
 *
 * Today the served side is the v1 storage serve shape; materialization v2's
 * rewriter is checked against the same scenarios when it lands (phase 3).
 *
 * Strict-origin mode (`PUBLISHER_TEST_STRICT_ORIGIN=1`, off by default;
 * src/test_helpers/conformance/strict_origin.ts has the whole contract): the
 * scenario's origin DuckDB (and each extra origin) compares strings under
 * `default_collation='nocase'`, the storage destination becomes a byte-exact
 * DuckDB of its own (`storage=` tables computed on the origin and copied in
 * through Parquet), a database table's schema and native-schema captures are
 * read as failed, and every {@link R4Fixture.run} is recorded and held to one
 * invariant: served equals live as strings. A spec reaching the destination
 * through {@link R4Fixture.duckdb} reaches the origin instead under the switch.
 */

import { captureTableContract } from "../../../src/service/materialization/run/column_contract_capture";
import {
   type ColumnContract,
   parseContract,
} from "../../../src/service/materialization/domain/column_contract";
import { refreshStringCapabilities } from "../../../src/service/materialization/serve/source_capability";
import { recordScopeFacts } from "../../../src/service/materialization/serve/scope_facts";
import { storedKeyCheckSql } from "../../../src/service/materialization/text/key_check_text";
import { expect, it } from "bun:test";
import { tryCompileMaterializeCompanion } from "../../../src/service/materialization/plan/materialize_compile";
import {
   assertInlinedJoinsUnique,
   keyCollationReader,
} from "../../../src/service/materialization/run/inline_uniqueness";
import {
   compileGrainJoinKeyChecks,
   compileParentKeyChecks,
   parentKeyCheckCompiler,
   tryCompileRollupCompanion,
} from "../../../src/service/materialization/plan/rollup_compile";
import {
   joinOneKey,
   joinOneKeysOf,
   joinedKeyNeedsOf,
   parentKeyNeedsOf,
   storedKeyChecksOf,
} from "../../../src/service/materialization/plan/rollup_plan";
import { SourceMap } from "../../../src/service/materialization/text/source_map";
import type { RollupVariantPlan } from "../../../src/service/materialization/domain/table_plans";
import {
   pairLeafKeyChecksOf,
   runKeyCheck,
} from "../../../src/service/materialization/run/inline_uniqueness";
import { createModelRuntime } from "../../../src/service/model_runtime";
import { tryCompilePersistedViewCompanion } from "../../../src/service/materialization/plan/persisted_view_compile";
import { extensionOverStoredModel } from "../../../src/service/materialization/plan/materialize_stored_chain";
import { type MaterializePlan } from "../../../src/service/materialization/domain/table_plans";
import {
   oneFileModel,
   planChainedDownstream,
} from "../../../src/service/materialization/run/materialization_build_session";
import { storageTablePath } from "../../../src/service/materialization/domain/storage_table_path";
import type { ServedCopyServe } from "../../../src/service/materialization/serve/served_copy_serve";
import {
   applyObservedColumns,
   deriveDatabaseServeBindings,
   kindFromPlan,
   persistStoredColumnsOf,
} from "../../../src/service/materialization/serve/bind";
import { capturedNativeSchema } from "../../../src/service/materialization/run/database_native_types";
import { capturedDatabaseSchema } from "../../../src/service/materialization/run/database_build_strategy";
import { observedDatabaseColumns } from "../../../src/service/materialization/run/database_column_read";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   type Connection,
   FixedConnectionMap,
   type GivenValue,
   InMemoryURLReader,
   MalloyConfig,
   modelDefToModelInfo,
   type PersistSource,
   type QueryRecord,
   Runtime,
} from "@malloydata/malloy";
import { unrecordedAudit } from "../../../src/service/access_record";
import type { PlannedTable } from "../../../src/service/materialization/serve/query_path";
import {
   buildSQLOf,
   deriveColumns,
   plannedSources,
} from "../../../src/service/materialization/plan/build_plan";
import { computePackageBuildPlan } from "../../../src/service/materialization/plan/build_plan_compile";
import {
   compilerBuildId,
   presentAs,
} from "../../../src/service/materialization/plan/addressing";
import { buildVirtualMap } from "../../../src/service/materialization/serve/bindings";
import {
   deriveServeBindings,
   makeSnapshot,
   type Binding,
} from "../../../src/service/materialization/domain/binding";
import {
   groupAliasesByName,
   planSourceIds,
} from "../../../src/service/materialization/domain/source_aliases";
import { declarableColumns } from "../../../src/service/materialization/stored_column_types";
import {
   castToDeclaredTypes,
   isCastConversionError,
   persistSourceDeclaredColumns,
   persistSourceQueryTimezone,
   wideIntegerColumns,
} from "../../../src/service/materialization/stored_column_types";
import type {
   FreshnessAwareManifestEntry,
   KeyUniqueness,
   ManifestEntry,
} from "../../../src/service/materialization/domain/types";
import { Model } from "../../../src/service/model";
import type { HydrationRuntime } from "../../../src/service/model_runtime";
import { malloyGivenToApi, type MalloyGiven } from "../../../src/service/given";
import { ModelPolicy } from "../../../src/service/model_policy";
import {
   orderingOfStruct,
   type ResultStructShape,
   type RowOrdering,
   withOrdering,
} from "../../../src/test_helpers/conformance/answer_difference";
import { QueryPrivileges } from "../../../src/service/model_query_request";
import {
   declinesOf,
   recordStrictCase,
   STRICT_ORIGIN,
   STRICT_ORIGIN_SETUP_SQL,
} from "../../../src/test_helpers/conformance/strict_origin";

/**
 * The storage destination every scenario builds into: the scenario's own
 * database, named `duckdb` like the connection, so `duckdb.<table>` resolves
 * as a catalog-qualified table, as it would against an attached destination.
 */
export const DESTINATION = "duckdb";

export interface R4Query {
   /** A short label, for failure messages. */
   name: string;
   /** A `run:` statement. */
   malloy: string;
   /** The caller's given values, for both runs. */
   givens?: Record<string, GivenValue>;
   /**
    * SQL over the seed tables that computes the right answer without Malloy,
    * as rows with the same column names. Checked against both runs.
    */
   truthSql?: string;
   /**
    * When the served run must NOT read storage (default false: it must). Such a
    * run reports no tier, or `live_fallback`.
    */
   expectLive?: boolean;
}

export interface R4Scenario {
   /** Model files by name; the first is the model queries run against. */
   files: Record<string, string>;
   /** SQL that creates and fills the source tables, run once. */
   seedSql: string[];
   /**
    * Build as a storage build did before it cast columns to their declared
    * types (ms2data/service#6642), to check what the serve side does with a
    * table an older build typed. Default false: the build casts, as it does now.
    */
   uncast?: boolean;
   /**
    * Build the generated `#(materialize)` sources (`<src>__mat`, in the
    * companion model) instead of the author's `#@ persist` sources, and hand
    * the model their plans, as a package with PUBLISHER_MATERIALIZE on does.
    */
   materialize?: boolean;
   /**
    * Pin the scenario's clock: Malloy's `now` (DuckDB's `LOCALTIMESTAMP`)
    * reads this instant, in builds and reads alike, until
    * {@link R4Fixture.setClock} moves it. Unpinned by default.
    */
   clock?: string;
   /**
    * Origin connections besides `duckdb`, by name, each a DuckDB of its own
    * with its seed SQL. A source on one is built there and its rows copied
    * into the destination, as a storage build does across connections.
    */
   origins?: Record<string, string[]>;
   /** Planned sources, by name, to leave unbuilt (no table, no binding). */
   unbuilt?: string[];
   /**
    * Run each `#(materialize)` plan's pre-build checks (an inlined join_one's
    * uniqueness, a pair table's keys) as a build does, and leave a source
    * whose check fails unbuilt, with the error on
    * {@link R4Fixture.checkFailures}. Default false.
    */
   checkKeys?: boolean;
   /**
    * Also build the generated `#(rollup)` rollups (the rollup companion
    * beside the entry model): a `storage=` rollup into the destination, a
    * database one into the scenario's own database under the build
    * manifest, as a package with PUBLISHER_MATERIALIZE on does.
    */
   preaggregate?: boolean;
   /**
    * With {@link preaggregate}: run each rollup's key check (known
    * limitation 29) once its table is built, as an auto-run does, and bind
    * what it found. `false` binds no check, as for a table a host's manifest
    * binds or a build that could not check; `"unique"` binds a pass without
    * running the check, as a check over earlier rows would have left it.
    */
   rollupKeyChecks?: boolean | "unique";
   /**
    * With {@link materialize}: run each pair table's leaf key check (known
    * limitation 40) once its table is built, on the source's connection, as
    * an auto-run does, and bind what it found. `false` binds no check, as
    * for a table a host's manifest binds or a build that could not check.
    * Default true.
    */
   pairLeafKeyChecks?: boolean;
   /**
    * Also build the generated `#@ persist` view sources (`<src>__<view>__view`,
    * in the persisted-view companion), as a package with PUBLISHER_MATERIALIZE
    * on does. Their refusals are on {@link R4Fixture.viewRefusals}.
    */
   persistedViews?: boolean;
   /**
    * Planned sources, by name, built in the database tier: each table is built in the
    * scenario's database and put in the build manifest, not a storage
    * binding. A `#@ persist` source's table is bound on the served copy with
    * the columns its build captured, as the package binds it, so its served
    * run reads the table as a real run does (harness_drift.component.spec.ts
    * holds the two together). A persisted view's companion source is read
    * through the view path.
    */
   database?: string[];
   /**
    * A warehouse other than DuckDB (a real Postgres) under `name`, the
    * scenario's default connection: the seed SQL runs on it, and each
    * database `#(materialize)` table is built in it, in `schema`, and read
    * by the served copy there. The scenario's DuckDB stays as the storage
    * destination. Database `#(materialize)` scenarios only.
    */
   warehouse?: {
      name: string;
      connection: Connection;
      schema: string;
   };
}

export type Row = Record<string, unknown>;

export {
   orderingOfStruct,
   rowDifference,
   type RowOrdering,
   withOrdering,
} from "../../../src/test_helpers/conformance/answer_difference";

export interface R4Run {
   live: Row[];
   served: Row[];
   servedFrom: string | null;
   /** Each result's fields with their wire types (a timeframe included). */
   liveFields: { name: string; type: unknown }[];
   servedFields: { name: string; type: unknown }[];
   /** Each result's whole wire schema: names, types, annotations, drill. */
   liveSchema: unknown[];
   servedSchema: unknown[];
   /** `served_copy` when the served copy on `virtual` answered. */
   servedVia?: string;
   /** The path report's `servedBy`: which table answered. */
   servedBy?: { kind: string; tableId?: string };
   truth?: Row[];
   /** The query that ran. */
   malloy?: string;
}

/** A built scenario: run queries against it. */
export interface R4Fixture {
   bindings: Binding[];
   /** Each built source's table id (its content address in the plan), by name. */
   tableIds: Record<string, string>;
   /**
    * For a `#(materialize)` scenario: the author sources each generated build
    * reads the tables of (Malloy's build order), by the author's source name.
    */
   buildReads: Record<string, string[]>;
   /**
    * For each `storage=` extension table (P10): the SQL its build ran in the
    * destination over its parent's stored table, by the author's source name.
    */
   storedBuildSQL: Record<string, string>;
   /** Each built source's stored table, by the author's source name. */
   physicalTables: Record<string, string>;
   /**
    * The SELECT each stored table was built from (cast to the declared types,
    * as a storage build casts), by the author's source name: what a refresh
    * reads again, for a test that refreshes a table in place.
    */
   builtSQL: Record<string, string>;
   /** With {@link R4Scenario.checkKeys}: each source a check left unbuilt, and why. */
   checkFailures: Record<string, string>;
   /** The scenario's database: its source tables and its stored ones. */
   duckdb: DuckDBConnection;
   /**
    * The storage destination its `storage=` tables are built in: the
    * scenario's database, or under strict-origin mode a database of its own.
    */
   destination: DuckDBConnection;
   /**
    * With {@link R4Scenario.preaggregate}: each database `#(rollup)`
    * rollup built, by its generated source name, to the table it was built
    * into in the scenario's database.
    */
   rollupTables: Record<string, string>;
   /** The model queries run against, for a test that reaches its internals. */
   model: Model;
   /** The scenario's package directory, where its model files are written. */
   packagePath: string;
   run(query: R4Query): Promise<R4Run>;
   /**
    * Point the model at `bindings` (`[]` for live), clearing the memoized
    * serve shape, so the next served query compiles it again. Kept apart from
    * {@link runAsIs} so a benchmark can do it outside its stopwatch.
    */
   setBindings(bindings: Binding[]): void;
   /** One query under the bindings already set, with nothing around it. */
   runAsIs(
      malloy: string,
      givens?: Record<string, GivenValue>,
   ): Promise<{
      rows: Row[];
      servedFrom: string | null;
      path: Awaited<ReturnType<Model["runQuery"]>>["path"];
   }>;
   /** The bound columns the serve side leaves off for their stored type. */
   typeMismatches(): ReturnType<Model["storedColumnTypeMismatches"]>;
   /** The served copy's problems after compiling it over {@link bindings}. */
   servedCopyProblems(): Promise<ReturnType<Model["servedCopyProblems"]>>;
   /** The annotation lines on a field of a source in the compiled served copy. */
   servedFieldNotes(source: string, field: string): Promise<string[]>;
   /** The model's served copy, bound to {@link bindings}. */
   servedCopy(): ServedCopyServe;
   /** Move a pinned clock (see {@link R4Scenario.clock}) for later runs. */
   setClock(at: string): void;
   /** Why the persisted-view planner refused a view, one sentence each. */
   viewRefusals: string[];
   /**
    * With {@link R4Scenario.preaggregate}: each `#(rollup)` declaration
    * the rollup planner refused, by its refusal reason (an invalid one's
    * code) and base source.
    */
   rollupRefusals: { reason: string; sourceName: string }[];
   /** For a `#(materialize)` scenario: each source's plan, by its name. */
   materializePlans: Record<string, MaterializePlan>;
   /** For a `#(materialize)` scenario: each source the plan refused, and why. */
   materializeRefusals: {
      sourceName: string;
      reason: string;
      message: string;
   }[];
   /**
    * Read every database table's columns from the scenario's database, as a
    * package's bind reads them, and hold the bindings and the build manifest
    * to them (`applyObservedColumns`): for a test that alters a table after
    * its build. Returns what the read found.
    */
   observeDatabaseColumns(): Promise<{
      unread: { sourceEntityId: string; reason: string }[];
      /** Tables that no longer match their column contracts, left out. */
      incompatible: {
         sourceEntityId: string;
         code: string;
         columns: string[];
      }[];
   }>;
   /** Rows of a stored table, by its physical name, with SQL over it. */
   storedSQL(
      sql: (table: (sourceName: string) => string) => string,
   ): Promise<Row[]>;
}

/**
 * A fresh DuckDB for one scenario, in its own directory. A file, not
 * `:memory:`: DuckDB shares an in-memory database by connection name, and
 * Malloy looks a connection up by that name, so every scenario's `duckdb`
 * would otherwise be one database.
 */
export function freshDuckDB(
   name: string,
   dir: string = scratchDir(),
): DuckDBConnection {
   const connection = STRICT_ORIGIN
      ? new DuckDBConnection({
           name,
           databasePath: path.join(dir, `${name}.db`),
           setupSQL: STRICT_ORIGIN_SETUP_SQL,
        })
      : new DuckDBConnection(name, path.join(dir, `${name}.db`));
   opened.push(connection);
   return connection;
}

/**
 * A DuckDB whose current time is pinned: every statement reads `clock` where
 * Malloy's `now` compiles to `LOCALTIMESTAMP`. DuckDB has no clock to set, so
 * the pin rewrites the statement; the scenario's own SQL never spells it.
 */
export class PinnedClockDuckDB extends DuckDBConnection {
   clock: string | undefined;
   private pin(sql: string): string {
      return this.clock === undefined
         ? sql
         : sql.replace(
              /\b(LOCALTIMESTAMP|CURRENT_TIMESTAMP)\b/g,
              `TIMESTAMP '${this.clock}'`,
           );
   }
   protected override runDuckDBQuery(
      sql: string,
   ): Promise<{ rows: QueryRecord[]; totalRows: number }> {
      return super.runDuckDBQuery(this.pin(sql));
   }
   override runSQLStream(
      sql: string,
      options?: Parameters<DuckDBConnection["runSQLStream"]>[1],
   ): ReturnType<DuckDBConnection["runSQLStream"]> {
      return super.runSQLStream(this.pin(sql), options);
   }
}

// Every connection and directory a scenario made, so disposeScenarios can
// close and remove them: an open DuckDB file is locked on Windows.
const opened: DuckDBConnection[] = [];
const scratchDirs: string[] = [];

function scratchDir(): string {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-r4-"));
   scratchDirs.push(dir);
   return dir;
}

/** Close every scenario's DuckDB and remove its directory. Call in afterAll. */
export async function disposeScenarios(): Promise<void> {
   for (const connection of opened.splice(0)) {
      await connection.close().catch(() => {});
   }
   for (const dir of scratchDirs.splice(0)) {
      fs.rmSync(dir, { recursive: true, force: true });
   }
}

/**
 * The scenario's files with every `#(materialize)` made database: its
 * `storage=` removed, and a `name=` added where it has none (a database one
 * needs one), so the same scenario runs against tables in the source's own
 * warehouse (phase 3 pull request 6).
 */
export function databaseFiles(
   files: Record<string, string>,
): Record<string, string> {
   let n = 0;
   return Object.fromEntries(
      Object.entries(files).map(([file, text]) => [
         file,
         text.replace(/^(\s*#\(materialize\))([^\n]*)$/gm, (_m, head, rest) => {
            let keys = (rest as string)
               .replace(/\s*\bstorage\s*=\s*("[^"]*"|\S+)/g, "")
               .trimEnd();
            if (!/\bname\s*=/.test(keys)) keys = ` name="r4c_${n++}"${keys}`;
            return `${head}${keys}`;
         }),
      ]),
   );
}

/**
 * Build every persist source of `scenario` and return a fixture that runs
 * queries live and served. With `R4_MATERIALIZE_TIER=database` in the
 * environment, a `#(materialize)` scenario runs database instead
 * ({@link databaseFiles}): an exploratory switch for running the whole R4
 * suite against database tables; the checked-in database parity lives in
 * served_copy_database.component.spec.ts.
 */
export async function buildScenario(scenario: R4Scenario): Promise<R4Fixture> {
   const exploringDatabase =
      process.env.R4_MATERIALIZE_TIER === "database" && !!scenario.materialize;
   if (exploringDatabase) {
      scenario = { ...scenario, files: databaseFiles(scenario.files) };
   }
   const dir = scratchDir();
   let duckdb: DuckDBConnection;
   let pinned: PinnedClockDuckDB | undefined;
   if (scenario.clock !== undefined) {
      pinned = STRICT_ORIGIN
         ? new PinnedClockDuckDB({
              name: "duckdb",
              databasePath: path.join(dir, "duckdb.db"),
              setupSQL: STRICT_ORIGIN_SETUP_SQL,
           })
         : new PinnedClockDuckDB("duckdb", path.join(dir, "duckdb.db"));
      pinned.clock = scenario.clock;
      opened.push(pinned);
      duckdb = pinned;
   } else {
      duckdb = freshDuckDB("duckdb", dir);
   }
   // The storage destination: the scenario's own database, or under strict
   // mode a byte-exact DuckDB of its own (its catalog named `duckdb` too).
   // A pinned clock pins the destination's too, which a served read runs on.
   let dest: DuckDBConnection = duckdb;
   let pinnedDest: PinnedClockDuckDB | undefined;
   if (STRICT_ORIGIN) {
      fs.mkdirSync(path.join(dir, "dest"));
      const destPath = path.join(dir, "dest", `${DESTINATION}.db`);
      if (pinned) {
         pinnedDest = new PinnedClockDuckDB(DESTINATION, destPath);
         pinnedDest.clock = scenario.clock;
         dest = pinnedDest;
      } else {
         dest = new DuckDBConnection(DESTINATION, destPath);
      }
      opened.push(dest);
   }
   const warehouse = scenario.warehouse;
   if (warehouse) {
      for (const sql of scenario.seedSql)
         await warehouse.connection.runSQL(sql);
   } else {
      for (const sql of scenario.seedSql) await duckdb.runSQL(sql);
   }
   // On disk, as a package's files are: the serve shape lifts a source's joins
   // and views verbatim from its file, and drops them when it cannot read it.
   for (const [file, text] of Object.entries(scenario.files)) {
      fs.writeFileSync(path.join(dir, file), text);
   }
   // pathToFileURL, not `file://${dir}`: on Windows `dir` is `D:\…`, and the
   // in-memory reader's keys must match the URL Malloy normalizes to. Each
   // file's own URL too, so a name needing escapes (`my model.malloy`) agrees.
   const root = `${pathToFileURL(dir).href}/`;
   const urlOf = (file: string) => pathToFileURL(path.join(dir, file)).href;

   const connections = new Map<string, Connection>([["duckdb", duckdb]]);
   if (warehouse) connections.set(warehouse.name, warehouse.connection);
   for (const [name, sql] of Object.entries(scenario.origins ?? {})) {
      const origin = freshDuckDB(name, dir);
      for (const statement of sql) await origin.runSQL(statement);
      connections.set(name, origin);
   }
   const authorConnections = new FixedConnectionMap(
      connections,
      warehouse?.name ?? "duckdb",
   );
   const [entry] = Object.keys(scenario.files);
   const urlReader = new InMemoryURLReader(
      new Map(
         Object.entries(scenario.files).map(([file, text]) => [
            urlOf(file),
            text,
         ]),
      ),
   );
   const runtime = new Runtime({ urlReader, connections: authorConnections });
   const materializer = runtime.loadModel(new URL(urlOf(entry)), {
      importBaseURL: new URL(root),
   });
   const compiled = await materializer.getModel();

   // Build each persist source with its real SQL.
   const entries: Record<string, ManifestEntry> = {};
   const plan: Record<string, { name: string; sourceEntityId: string }> = {};
   // eslint-disable-next-line @typescript-eslint/no-explicit-any
   const authorDef = (compiled as any)._modelDef;
   const materializeRefusals: R4Fixture["materializeRefusals"] = [];
   const companion = scenario.materialize
      ? await tryCompileMaterializeCompanion({
           packagePath: dir,
           modelPath: entry,
           contents: authorDef.contents,
           givens: authorDef.givens ?? {},
           getRuntime: async (overlay) => ({
              runtime: new Runtime({
                 urlReader: new InMemoryURLReader(
                    new Map([
                       ...Object.entries(scenario.files).map(
                          ([file, text]) => [urlOf(file), text] as const,
                       ),
                       ...overlay,
                    ]),
                 ),
                 connections: authorConnections,
              }),
              importBaseURL: new URL(root),
           }),
           // P9's probes, against the author's model, as the build plan runs them.
           probe: materializer,
        }).then((c) => {
           for (const r of c.refused) {
              materializeRefusals.push({
                 sourceName: r.sourceName,
                 reason:
                    "refused" in r.outcome
                       ? r.outcome.refused.reason
                       : r.outcome.malformed,
                 message: r.reason,
              });
           }
           return c.generated;
        })
      : undefined;
   if (scenario.materialize && !companion) {
      throw new Error("the #(materialize) companion did not compile");
   }
   const materializeByName = new Map(
      (companion?.plans ?? []).map((p) => [p.buildSourceName, p]),
   );
   // A generated build source is presented as the author's source, as the
   // package's build plan presents it (collectGeneratedMaterialize).
   const sources = companion
      ? plannedSources(
           await companion.runtime.getBuildTargets(companion.model),
        ).flatMap((s) => {
           const p = materializeByName.get(s.name);
           return p
              ? [presentAs(s, { name: p.sourceName, sourceID: p.sourceID })]
              : [];
        })
      : !compiled
             .tagParse({ prefix: /^##!\s*/ })
             .tag.has("experimental", "persistence")
        ? []
        : plannedSources(await runtime.getBuildTargets(compiled));
   // `#(rollup)`: the rollup companion's targets, built beside the rest.
   // Compiled as a package compiles it, with the package's connections, so
   // its build ids are the ones a served query looks up.
   const rollups = scenario.preaggregate
      ? await tryCompileRollupCompanion({
           packagePath: dir,
           modelPath: entry,
           modelDef: authorDef,
           getRuntime: async (overlay) =>
              createModelRuntime(dir, entry, new Map([["duckdb", duckdb]]), {
                 overlay,
              }),
        })
      : undefined;
   if (scenario.preaggregate && !rollups?.generated) {
      throw new Error(
         `the #(rollup) companion did not compile: ${JSON.stringify(rollups?.refused)}`,
      );
   }
   // A rollup whose build reads a given is left out, as the package's build
   // plan leaves it out (`rollup-not-built`, reason
   // `reads_given`).
   const allRollupTargets = rollups?.generated
      ? await rollups.generated.runtime.getBuildTargets(rollups.generated.model)
      : undefined;
   const rollupTargets = allRollupTargets
      ? {
           ...allRollupTargets,
           connections: allRollupTargets.connections.map((c) => ({
              ...c,
              targets: c.targets.filter((t) => !t.readsGivens),
           })),
        }
      : undefined;
   const rollupPlanByName = new Map(
      (rollups?.generated?.plans ?? []).map((p) => [p.rollupSourceName, p]),
   );
   // A database rollup: built into the scenario's database, read through the
   // build manifest keyed by its build id.
   const databaseEntries: Record<
      string,
      {
         tableName: string;
         keyUniqueness?: KeyUniqueness;
         schema?: { name: string; type: string }[];
         heldRead?: FreshnessAwareManifestEntry["heldRead"];
         leftOutColumns?: string[];
         contract?: unknown;
      }
   > = {};
   // The join_ones a package's build reads the rollups' key checks for.
   const joinOneKeys = joinOneKeysOf(SourceMap.of(authorDef));
   // The query sources' primary key checks, compiled as a package's build
   // plan compiles them: against the author's model.
   if (rollups?.generated) {
      await compileParentKeyChecks(
         rollups.generated.plans,
         parentKeyNeedsOf(SourceMap.of(authorDef)).map((need) => ({
            need,
            compile: parentKeyCheckCompiler(materializer),
         })),
         joinedKeyNeedsOf(SourceMap.of(authorDef)).map((need) => ({
            need,
            compile: parentKeyCheckCompiler(materializer),
         })),
      );
      // The grain join key checks, as a run's plan compiles them: over the
      // joined source by its name in the author's model. No source here is
      // stored upstream of a rollup's join.
      const authorMap = SourceMap.of(authorDef);
      await compileGrainJoinKeyChecks(
         rollups.generated.plans,
         (sourceID) => authorMap.joinsOf(sourceID),
         (sourceID) => {
            const node = authorMap.node(sourceID);
            if (node?.name === undefined) return undefined;
            return {
               name: node.name,
               connectionName: "duckdb",
               reads: () => [sourceID],
               declaration: node.def,
               compile: parentKeyCheckCompiler(materializer),
            };
         },
         new Set(),
      );
   }
   // A rollup's grain join key checks run once its table is built, as an
   // auto-run runs them (`checkRollupKeys`), by `<join>.<keyColumn>`.
   const grainJoinKeysOf = async (
      plan: RollupVariantPlan | undefined,
   ): Promise<Record<string, boolean> | undefined> => {
      const checks = scenario.rollupKeyChecks ?? true;
      if (checks === false || !plan?.grainJoinKeyChecks?.length) {
         return undefined;
      }
      const out: Record<string, boolean> = {};
      for (const check of plan.grainJoinKeyChecks) {
         const record =
            checks === "unique"
               ? { unique: true }
               : await runKeyCheck(
                    check,
                    connections.get(check.connectionName ?? "duckdb") ?? duckdb,
                 );
         if (record) out[`${check.join}.${check.keyColumn}`] = record.unique;
      }
      return out;
   };
   const rollupPlanned: [
      string,
      {
         sourceID: string;
         name: string;
         sourceEntityId: string;
         origin: "rollup";
      },
   ][] = [];
   for (const connection of rollupTargets?.connections ?? []) {
      for (const target of connection.targets) {
         const source = target.sources[0];
         const plan = source && rollupPlanByName.get(source.name);
         if (!source || !plan || plan.storage !== undefined) continue;
         const table = `r4_rollup_${Object.keys(databaseEntries).length}`;
         await duckdb.runSQL(
            `CREATE TABLE ${table} AS ${target.buildSQL({ entries: {} })}`,
         );
         // Its columns, captured as a database build captures them.
         const rollupSchema = await strictCapture(capturedDatabaseSchema, {
            connection: duckdb,
            physicalTableName: table,
            dialect: duckdb.dialectName,
            sourceName: source.name,
         });
         databaseEntries[target.buildId] = {
            tableName: table,
            ...(rollupSchema ? { schema: rollupSchema } : {}),
            // Its column contract, as a build records it.
            contract: await captureTableContract({
               connection: duckdb,
               tableName: table,
               tier: "database",
            }),
         };
         const check = plan.keyCheck;
         const checks = scenario.rollupKeyChecks ?? true;
         if (
            check &&
            checks !== false &&
            joinOneKeys.has(joinOneKey(plan.baseSourceID, check.keyColumn))
         ) {
            const record =
               checks === "unique"
                  ? { keyColumn: check.keyColumn, unique: true }
                  : await runKeyCheck(check, duckdb);
            if (record) {
               databaseEntries[target.buildId].keyUniqueness = {
                  keyColumn: record.keyColumn,
                  unique: record.unique,
               };
            }
         }
         if (checks !== false && (plan.parentKeyChecks ?? []).length > 0) {
            const parentKeys: Record<string, boolean> = {};
            const parentKeyColumns: Record<string, string> = {};
            for (const parent of plan.parentKeyChecks ?? []) {
               const record =
                  checks === "unique"
                     ? { unique: true }
                     : await runKeyCheck(parent, duckdb);
               if (record) {
                  parentKeys[parent.sourceID] = record.unique;
                  parentKeyColumns[parent.sourceID] = parent.keyColumn;
               }
            }
            databaseEntries[target.buildId].keyUniqueness = {
               ...databaseEntries[target.buildId].keyUniqueness,
               parentKeys,
               parentKeyColumns,
            };
         }
         const grainJoinKeys = await grainJoinKeysOf(plan);
         if (grainJoinKeys) {
            databaseEntries[target.buildId].keyUniqueness = {
               ...databaseEntries[target.buildId].keyUniqueness,
               grainJoinKeys,
            };
         }
         rollupPlanned.push([
            source.sourceID,
            {
               sourceID: source.sourceID,
               name: source.name,
               sourceEntityId: target.buildId,
               origin: "rollup",
            },
         ]);
      }
   }
   const storageRollups = rollupTargets
      ? plannedSources(rollupTargets).filter(
           (s) => rollupPlanByName.get(s.name)?.storage !== undefined,
        )
      : [];
   const rollupOrigin = new Set(storageRollups.map((s) => s.sourceID));
   sources.push(...storageRollups);
   // `#@ persist` views (phase 4, P14): their generated build sources keep
   // their own sourceIDs, as the package's build plan keeps them.
   const viewRefusals: string[] = [];
   const viewBuildSourceIDs = new Set<string>();
   if (scenario.persistedViews) {
      const views = await tryCompilePersistedViewCompanion({
         packagePath: dir,
         modelPath: entry,
         modelDef: authorDef,
         materializer,
         getRuntime: async (overlay) => ({
            runtime: new Runtime({
               urlReader: new InMemoryURLReader(
                  new Map([
                     ...Object.entries(scenario.files).map(
                        ([file, text]) => [urlOf(file), text] as const,
                     ),
                     ...overlay,
                  ]),
               ),
               connections: authorConnections,
            }),
            importBaseURL: new URL(root),
         }),
      });
      viewRefusals.push(...views.refused.map((r) => r.reason));
      if (views.generated) {
         const targets = await views.generated.runtime.getBuildTargets(
            views.generated.model,
         );
         const names = new Set(
            views.generated.plans.map((p) => p.buildSourceName),
         );
         for (const p of views.generated.plans) {
            viewBuildSourceIDs.add(p.buildSourceID);
         }
         for (const target of targets.connections.flatMap((c) => c.targets)) {
            if (target.readsGivens) {
               for (const s of target.sources) {
                  if (names.has(s.name)) viewRefusals.push("reads a given");
               }
            }
         }
         sources.push(
            ...plannedSources({
               ...targets,
               connections: targets.connections.map((c) => ({
                  ...c,
                  targets: c.targets.filter((t) => !t.readsGivens),
               })),
            }).filter((s) => names.has(s.name)),
         );
      }
   }
   const buildReads: Record<string, string[]> = {};
   if (companion) {
      const targets = await companion.runtime.getBuildTargets(companion.model);
      for (const connection of targets.connections) {
         for (const target of connection.targets) {
            const reads = target.dependsOn
               .flatMap((d) => d.sources.map((s) => s.name))
               .flatMap((n) => {
                  const p = materializeByName.get(n);
                  return p ? [p.sourceName] : [];
               });
            for (const s of target.sources) {
               const p = materializeByName.get(s.name);
               if (p) buildReads[p.sourceName] = reads;
            }
         }
      }
   }
   const materializePlans: Record<string, MaterializePlan> = {};
   for (const plan of companion?.plans ?? []) {
      materializePlans[plan.sourceID] = plan;
   }
   // A database `#(materialize)` source (no `storage=`): built into the
   // scenario's own database, the source's connection, and read by the
   // served copy there (phase 3 pull request 6).
   const databaseMaterialize = (source: (typeof sources)[number]) => {
      const p = materializePlans[source.sourceID];
      return p !== undefined && p.persist.storage === undefined;
   };
   // A database table is looked up by the compiler under its own build id.
   const entityIdOf = (source: (typeof sources)[number], i: number) =>
      scenario.database?.includes(source.name) || databaseMaterialize(source)
         ? compilerBuildId(source)
         : `h${i}`;
   sources.forEach((source, i) => {
      plan[source.sourceID] = {
         name: source.name,
         sourceEntityId: entityIdOf(source, i),
      };
   });
   // Each built source's entry by sourceID, for an extension table built over
   // its parent's stored table.
   const entryBySourceID = new Map<string, ManifestEntry>();
   const storedBuildSQL: Record<string, string> = {};
   // The database tables the served copy binds: each `#(materialize)` one
   // and each `#@ persist` one, as the package binds them.
   const databaseServeEntries: Record<
      string,
      {
         tableName: string;
         connectionName: string;
         schema?: { name: string; type: string }[];
         nativeSchema?: { name: string; type: string }[];
         keyUniqueness?: KeyUniqueness;
         contract?: unknown;
      }
   > = {};
   // A pair table's leaf key checks, run on the source's own connection once
   // its table is built, as an auto-run runs them: by the leaf's sourceID.
   const pairLeafKeys = async (
      source: (typeof sources)[number],
   ): Promise<KeyUniqueness | undefined> => {
      if (scenario.pairLeafKeyChecks === false) return undefined;
      const checks = pairLeafKeyChecksOf(materializePlans[source.sourceID]);
      if (checks.length === 0) return undefined;
      const on = connections.get(source.connectionName) ?? duckdb;
      const parentKeys: Record<string, boolean> = {};
      const parentKeyColumns: Record<string, string> = {};
      for (const check of checks) {
         const record = await runKeyCheck(check, on);
         if (record) {
            parentKeys[check.sourceID] = record.unique;
            parentKeyColumns[check.sourceID] = check.keyColumn;
         }
      }
      return { parentKeys, parentKeyColumns };
   };
   const builtSQL: Record<string, string> = {};
   const checkFailures: Record<string, string> = {};
   // The stored-table key checks a package's build plan asks for.
   const authorMap = SourceMap.of(authorDef);
   const storedKeyChecks = storedKeyChecksOf(
      rollups?.generated?.plans ?? [],
      parentKeyNeedsOf(authorMap),
      (sourceID) => {
         const key = (authorMap.node(sourceID)?.def as { primaryKey?: unknown })
            ?.primaryKey;
         return typeof key === "string" ? key : undefined;
      },
      sources
         .map((source) => source.sourceID)
         .filter((sourceID) => !rollupOrigin.has(sourceID)),
   );
   for (const [i, source] of sources.entries()) {
      if (scenario.unbuilt?.includes(source.name)) continue;
      if (scenario.checkKeys) {
         try {
            await assertInlinedJoinsUnique(
               materializePlans[source.sourceID],
               duckdb,
               undefined,
               undefined,
               keyCollationReader("duckdb", duckdb),
            );
         } catch (err) {
            checkFailures[source.name] =
               err instanceof Error ? err.message : String(err);
            continue;
         }
      }
      if (databaseMaterialize(source)) {
         // As a database build builds it: its own SQL, in its warehouse,
         // reading a database parent's table through the build manifest.
         const table =
            warehouse && source.connectionName === warehouse.name
               ? `${warehouse.schema}.r4_${source.name}_${i}`
               : `r4_${source.name}_${i}`;
         const builder = connections.get(source.connectionName) ?? duckdb;
         await builder.runSQL(
            `CREATE TABLE ${table} AS ${buildSQLOf(source, {
               entries: { ...databaseEntries },
            })}`,
         );
         databaseEntries[entityIdOf(source, i)] = { tableName: table };
         // The warehouse's own column types, captured as a database build
         // captures them (database_native_types.ts).
         const nativeSchema = await strictCapture(capturedNativeSchema, {
            run: (sql) => builder.runSQL(sql, { rowLimit: 100_000 }),
            physicalTableName: table,
            dialect: builder.dialectName,
            sourceName: source.name,
         });
         // And its columns, read back as a database build reads them
         // (database_build_strategy.ts), which its binding declares.
         const schema = await strictCapture(capturedDatabaseSchema, {
            connection: builder,
            physicalTableName: table,
            dialect: builder.dialectName,
            sourceName: source.name,
         });
         const leafKeys = await pairLeafKeys(source);
         databaseServeEntries[entityIdOf(source, i)] = {
            tableName: table,
            connectionName: source.connectionName,
            ...(schema ? { schema } : {}),
            ...(nativeSchema ? { nativeSchema } : {}),
            ...(leafKeys ? { keyUniqueness: leafKeys } : {}),
            // Its column contract, as a build records it.
            contract: await captureTableContract({
               connection: builder,
               tableName: table,
               tier: "database",
            }),
         };
         continue;
      }
      if (scenario.database?.includes(source.name)) {
         const table = `r4_${source.name}_${i}`;
         await duckdb.runSQL(
            `CREATE TABLE ${table} AS ${buildSQLOf(source, { entries: {} })}`,
         );
         databaseEntries[entityIdOf(source, i)] = { tableName: table };
         // Its columns and their warehouse types, captured as a database
         // build captures them (database_build_strategy.ts), which the
         // served copy's binding of a `#@ persist` table declares.
         const schema = await strictCapture(capturedDatabaseSchema, {
            connection: duckdb,
            physicalTableName: table,
            dialect: duckdb.dialectName,
            sourceName: source.name,
         });
         const nativeSchema = await strictCapture(capturedNativeSchema, {
            run: (sql) => duckdb.runSQL(sql, { rowLimit: 100_000 }),
            physicalTableName: table,
            dialect: duckdb.dialectName,
            sourceName: source.name,
         });
         databaseServeEntries[entityIdOf(source, i)] = {
            tableName: table,
            // Its column contract, as a build records it.
            contract: await captureTableContract({
               connection: duckdb,
               tableName: table,
               tier: "database",
            }),
            // The connection the build wrote it on, as a build's entry
            // records it, so the bind's connection check runs.
            connectionName: source.connectionName,
            ...(schema ? { schema } : {}),
            ...(nativeSchema ? { nativeSchema } : {}),
         };
         continue;
      }
      const table = `r4_${source.name}_${i}`;
      // A `storage=` extension table (P10) is built as its storage build
      // builds it: from its plan's chain, over its parent's stored table, in
      // the destination alone. Any other source from its own SQL.
      const over = materializePlans[source.sourceID]?.buildsOver;
      const parentEntry = over?.overStored
         ? entryBySourceID.get(over.sourceID)
         : undefined;
      let built: { sql: string; source: PersistSource } = {
         sql: buildSQLOf(source, { entries: {} }),
         source,
      };
      if (over?.overStored && parentEntry) {
         const schema = (parentEntry.schema ?? []).map((c) => ({
            name: c.name as string,
            type: c.type as string,
         }));
         const planned = await planChainedDownstream({
            model: oneFileModel(
               extensionOverStoredModel({
                  plan: materializePlans[source.sourceID],
                  chain: over.overStored,
                  connectionName: DESTINATION,
                  virtualHandle: parentEntry.sourceEntityId,
                  columns: declarableColumns(schema).declared.map((c) => ({
                     name: c.name,
                     type: c.malloyType,
                  })),
               }),
            ),
            downstreamName: materializePlans[source.sourceID].buildSourceName,
            virtualMap: buildVirtualMap([
               {
                  kind: "persist",
                  tier: "storage",
                  sourceName: over.overStored.parentBuildSourceName,
                  destinationName: DESTINATION,
                  virtualHandle: parentEntry.sourceEntityId,
                  tablePath: storageTablePath(
                     DESTINATION,
                     parentEntry.physicalTableName,
                  ),
                  schema,
               },
            ]),
            connections: new FixedConnectionMap(
               new Map([[DESTINATION, dest]]),
               DESTINATION,
            ),
         });
         built = { sql: planned.sql, source: planned.downstream };
         storedBuildSQL[source.name] = planned.sql;
      }
      const origin = connections.get(source.connectionName);
      // Where the SELECT runs: an extension table's over its parent's stored
      // table in the destination, any other on its origin. Under strict mode
      // the destination is a database of its own, so an origin's rows are
      // copied in through Parquet, as from any other origin.
      const builder =
         over?.overStored && parentEntry ? dest : (origin ?? duckdb);
      // Cast to the declared types as the storage build does, a 128-bit
      // integer computed in DuckDB stored as DECIMAL(38,0) (P4-01).
      const computedInDuckDB = !origin || origin === duckdb;
      const select = scenario.uncast
         ? built.sql
         : castToDeclaredTypes(
              built.sql,
              persistSourceDeclaredColumns(built.source),
              {
                 queryTimezone: persistSourceQueryTimezone(built.source),
                 exactIntegers: computedInDuckDB
                    ? wideIntegerColumns(
                         (
                            await (builder === dest ? dest : duckdb).runSQL(
                               `DESCRIBE (${built.sql})`,
                               { rowLimit: 10_000 },
                            )
                         ).rows.map((r) => ({
                            name: String(r.column_name),
                            type: String(r.column_type),
                         })),
                      )
                    : [],
              },
           );
      builtSQL[source.name] = select;
      if (builder !== dest) {
         // Built on its origin, its rows copied into the destination.
         const file = path.join(dir, `${table}.parquet`);
         const copy = (sql: string) =>
            builder.runSQL(`COPY (${sql}) TO '${file}' (FORMAT parquet)`);
         try {
            await copy(select);
         } catch (err) {
            // Strict mode only, as below: a value the casts cannot convert
            // stores the computed types instead.
            if (!STRICT_ORIGIN || !isCastConversionError(err)) throw err;
            builtSQL[source.name] = built.sql;
            await copy(built.sql);
         }
         await dest.runSQL(
            `CREATE TABLE ${DESTINATION}.${table} AS SELECT * FROM read_parquet('${file}')`,
         );
      } else {
         try {
            await dest.runSQL(
               `CREATE TABLE ${DESTINATION}.${table} AS ${select}`,
            );
         } catch (err) {
            // As the storage build does: a value the casts cannot convert
            // stores the computed types instead.
            if (!isCastConversionError(err)) throw err;
            builtSQL[source.name] = built.sql;
            await dest.runSQL(
               `CREATE TABLE ${DESTINATION}.${table} AS ${built.sql}`,
            );
         }
      }
      // runSQL returns 10 rows unless told otherwise: one per column here.
      const described = await dest.runSQL(`DESCRIBE ${DESTINATION}.${table}`, {
         rowLimit: 10_000,
      });
      entries[`h${i}`] = {
         sourceEntityId: `h${i}`,
         sourceName: source.name,
         physicalTableName: table,
         connectionName: "duckdb",
         storageDestinationName: DESTINATION,
         schema: (
            described.rows as { column_name: string; column_type: string }[]
         ).map((c) => ({ name: c.column_name, type: c.column_type })),
         realization: "COPY",
         rowCount: null,
         ...(rollupOrigin.has(source.sourceID) ? { origin: "rollup" } : {}),
         // Its column contract's stored side, as a build records it (the
         // live side is the source probe's here).
         contract: await captureTableContract({
            connection: dest,
            tableName: `${DESTINATION}.${table}`,
            tier: "storage",
         }).catch(() => undefined),
      } as ManifestEntry;
      const leafKeys = await pairLeafKeys(source);
      if (leafKeys) {
         (
            entries[`h${i}`] as ManifestEntry & {
               keyUniqueness?: KeyUniqueness;
            }
         ).keyUniqueness = leafKeys;
      }
      // A stored source's primary key, checked over its table as its build
      // checks it, when a storage rollup is read through a join on it.
      const storedKey = storedKeyChecks[source.sourceID];
      const checks = scenario.rollupKeyChecks ?? true;
      if (
         storedKey !== undefined &&
         checks !== false &&
         entries[`h${i}`].schema?.some((c) => c.name === storedKey)
      ) {
         const record =
            checks === "unique"
               ? { unique: true }
               : await runKeyCheck(
                    {
                       keyColumn: storedKey,
                       sql: storedKeyCheckSql(
                          `${DESTINATION}.${table}`,
                          storedKey,
                       ),
                    },
                    dest,
                 );
         if (record) {
            const entry = entries[`h${i}`] as ManifestEntry & {
               keyUniqueness?: KeyUniqueness;
            };
            entry.keyUniqueness = {
               parentKeys: {
                  ...entry.keyUniqueness?.parentKeys,
                  [source.sourceID]: record.unique,
               },
               parentKeyColumns: {
                  ...entry.keyUniqueness?.parentKeyColumns,
                  [source.sourceID]: storedKey,
               },
            };
         }
      }
      // A storage rollup's base key check, run on the base's connection
      // over its rows, as its build runs it (`compileParentKeyChecks`).
      const rollupChecks = rollupOrigin.has(source.sourceID)
         ? (rollupPlanByName.get(source.name)?.parentKeyChecks ?? [])
         : [];
      if (rollupChecks.length > 0 && checks !== false) {
         const parentKeys: Record<string, boolean> = {};
         const parentKeyColumns: Record<string, string> = {};
         for (const parent of rollupChecks) {
            const record =
               checks === "unique"
                  ? { unique: true }
                  : await runKeyCheck(
                       parent,
                       connections.get(parent.connectionName ?? "duckdb") ??
                          duckdb,
                    );
            if (record) {
               parentKeys[parent.sourceID] = record.unique;
               parentKeyColumns[parent.sourceID] = parent.keyColumn;
            }
         }
         const entry = entries[`h${i}`] as ManifestEntry & {
            keyUniqueness?: KeyUniqueness;
         };
         entry.keyUniqueness = {
            ...entry.keyUniqueness,
            parentKeys: { ...entry.keyUniqueness?.parentKeys, ...parentKeys },
            parentKeyColumns: {
               ...entry.keyUniqueness?.parentKeyColumns,
               ...parentKeyColumns,
            },
         };
      }
      // A storage rollup's own key check (known limitation 29), run on its
      // base's connection over the rows its build reads, as a database
      // one's is, when a join_one is keyed on its grain.
      const rollupKey = rollupOrigin.has(source.sourceID)
         ? rollupPlanByName.get(source.name)?.keyCheck
         : undefined;
      if (
         rollupKey &&
         checks !== false &&
         joinOneKeys.has(
            joinOneKey(
               rollupPlanByName.get(source.name)?.baseSourceID ?? "",
               rollupKey.keyColumn,
            ),
         )
      ) {
         const record =
            checks === "unique"
               ? { keyColumn: rollupKey.keyColumn, unique: true }
               : await runKeyCheck(
                    rollupKey,
                    connections.get(source.connectionName) ?? duckdb,
                 );
         if (record) {
            const entry = entries[`h${i}`] as ManifestEntry & {
               keyUniqueness?: KeyUniqueness;
            };
            entry.keyUniqueness = {
               ...entry.keyUniqueness,
               keyColumn: record.keyColumn,
               unique: record.unique,
            };
         }
      }
      const grainJoinKeys = rollupOrigin.has(source.sourceID)
         ? await grainJoinKeysOf(rollupPlanByName.get(source.name))
         : undefined;
      if (grainJoinKeys) {
         const entry = entries[`h${i}`] as ManifestEntry & {
            keyUniqueness?: KeyUniqueness;
         };
         entry.keyUniqueness = { ...entry.keyUniqueness, grainJoinKeys };
      }
      entryBySourceID.set(source.sourceID, entries[`h${i}`]);
   }
   // Each kind read off the plan, as the package's bind reads it.
   const kinds = {
      materializeSourceIDs: new Set(Object.keys(materializePlans)),
      viewBuildSourceIDs,
   };
   // The database tier's eligibility, decided by the package's own build
   // plan compile over the scenario's files (collectDatabaseSourceEligibility:
   // the authorize gate, `@env.`, a table shared across gates), so a
   // database table binds only where a package would bind it. Compiled only
   // when a database table was built.
   const databaseEligible = await databaseEligibilityOf(
      Object.keys(databaseServeEntries).length > 0,
      { dir, files: Object.keys(scenario.files), connections },
   );
   const bindings = [
      ...deriveServeBindings(
         entries,
         groupAliasesByName(Object.values(plan)),
         undefined,
         planSourceIds(plan),
      ).map((b) => ({ ...b, kind: kindFromPlan(b, kinds) })),
      // The database `#(materialize)` and `#@ persist` tables, through the
      // package's own derivation: a `#@ persist` one is read by the served
      // copy re-rooted on it, as a real run reads it.
      ...deriveDatabaseServeBindings({
         entries: databaseServeEntries,
         planSources: Object.fromEntries(
            sources.map((source) => [
               source.sourceID,
               {
                  name: source.name,
                  sourceEntityId: plan[source.sourceID].sourceEntityId,
                  connectionName: source.connectionName,
                  dialect: source.dialectName,
               },
            ]),
         ),
         materializePlans,
         eligible: databaseEligible,
         // A fallback only: each table's build captured its schema above.
         persistSchema: (sourceID) =>
            persistStoredColumnsOf(authorMap.node(sourceID)?.def),
         notPersist: (sourceID) => viewBuildSourceIDs.has(sourceID),
      }),
   ];

   const modelDef = authorDef;
   // The plan's catalog, as a package hands it to its models, so the path
   // report names each stored table by its content address.
   // The manifest is passed only on a served run, so a live run reads live.
   let manifestOn = false;
   const policy = ModelPolicy.fixed({
      snapshot: () => makeSnapshot([], manifestOn ? databaseEntries : {}),
      materializedTables: {
         planned: new Map<string, PlannedTable>([
            ...sources.map(
               (source) =>
                  [
                     source.sourceID,
                     {
                        sourceID: source.sourceID,
                        name: source.name,
                        sourceEntityId: plan[source.sourceID].sourceEntityId,
                        origin: rollupOrigin.has(source.sourceID)
                           ? ("rollup" as const)
                           : ("persist" as const),
                        // A rollup's declared columns, as the package's
                        // catalog carries them from its plan.
                        ...(rollupOrigin.has(source.sourceID)
                           ? {
                                columns: deriveColumns(source).flatMap((c) =>
                                   c.name && c.type
                                      ? [{ name: c.name, type: c.type }]
                                      : [],
                                ),
                             }
                           : {}),
                     },
                  ] as const,
            ),
            ...rollupPlanned,
         ]),
         bound: databaseEntries,
      },
      preaggregateEntityIds: new Set(
         rollupPlanned.map(([, p]) => p.sourceEntityId),
      ),
   });
   const model = new Model({
      packageName: "r4",
      modelPath: entry,
      dataStyles: {},
      modelType: "model",
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      modelMaterializer: materializer as any,
      modelDef,
      modelInfo: modelDefToModelInfo(modelDef),
      // The model's given surface, as a package derives it, so a row-level
      // gate reading a given can be decided.
      givens: (
         Array.from(compiled.givens.values()) as unknown as MalloyGiven[]
      ).map(malloyGivenToApi),
      // A row-level gate grafts through the model's runtime, as a package's does.
      gateRuntime: runtime as unknown as HydrationRuntime,
      policy,
   });
   const serveConfig = new MalloyConfig({ connections: {} });
   serveConfig.wrapConnections(
      () => new FixedConnectionMap(new Map([[DESTINATION, dest]]), DESTINATION),
   );
   model.setServeDestinationConfig(() => serveConfig);
   // The served copy (materialization v2) compiles the author's own files with
   // the package's connections; only routed when its setting is on.
   model.setServedCopyContext(dir, connections, materializePlans);
   // What a bind records for read admission's lookups: each table's column
   // contract, and how each source compares its strings.
   const contracts = new Map<string, ColumnContract>();
   for (const [id, e] of [
      ...Object.entries(entries),
      ...Object.entries(databaseServeEntries),
      ...Object.entries(databaseEntries),
   ]) {
      const contract = parseContract((e as { contract?: unknown }).contract);
      if (contract) contracts.set(id, contract);
   }
   model.setServeBindings([], contracts);
   model.setStringCapabilityReader(refreshStringCapabilities);
   model.setScopeFactsRecorder(recordScopeFacts);
   await model.refreshStringCapabilities();
   // And, as the bind commit that serves these tables does, what each
   // source's gates and row scope read over them (a run sets the bindings
   // beside the package, with no commit). The served copy is not compiled
   // here, so a scenario that alters a table first still compiles over it:
   // its lane is recorded after the first served run compiles it.
   model.setServeBindings(bindings);
   await model.recordScopeFactsOver();
   model.setServeBindings([]);
   let laneRecorded = false;

   // The ordering the author's query asks for, from compiling it against the
   // author's model: the served answer is held to it, not to its own.
   const orderingOf = async (
      malloy: string,
      givens?: Record<string, GivenValue>,
   ): Promise<RowOrdering | undefined> => {
      try {
         const prepared = await materializer
            .loadQuery(malloy, givens ? { givens } : {})
            .getPreparedResult();
         const structs = prepared._rawQuery.structs;
         const result = structs[structs.length - 1];
         return result
            ? orderingOfStruct(result as unknown as ResultStructShape)
            : undefined;
      } catch {
         // A query the author's model alone cannot compile (one that only
         // the served side answers): its rows carry no ordering, and
         // rowDifference reads them strictly.
         return undefined;
      }
   };

   const runOnce = async (
      malloy: string,
      givens?: Record<string, GivenValue>,
   ) => {
      const ordering = await orderingOf(malloy, givens);
      const result = await model.runQuery(
         unrecordedAudit(),
         { query: malloy, filterParams: {}, ...(givens ? { givens } : {}) },
         QueryPrivileges.of({ bypassFilters: true }),
      );
      return {
         rows: withOrdering(result.compactResult as unknown as Row[], ordering),
         // The result's field types as the wire carries them (a timeframe
         // included), so a test can hold served metadata to live's.
         fields: (result.result?.schema?.fields ?? []).map((f) => ({
            name: f.name,
            type: (f as { type?: unknown }).type,
         })),
         schema: (result.result?.schema?.fields ?? []) as unknown[],
         servedFrom: result.servedFrom,
         path: result.path,
      };
   };

   const physicalNames = new Map([
      ...Object.values(entries).map(
         (e) => [e.sourceName, e.physicalTableName] as const,
      ),
      ...bindings
         .filter((b) => b.tier === "database")
         .map((b) => [b.sourceName, b.tablePath] as const),
   ]);
   return {
      bindings,
      packagePath: dir,
      tableIds: Object.fromEntries(
         Object.values(plan).map((p) => [p.name, p.sourceEntityId]),
      ),
      buildReads,
      storedBuildSQL,
      physicalTables: Object.fromEntries(physicalNames),
      builtSQL,
      checkFailures,
      duckdb,
      destination: dest,
      model,
      viewRefusals,
      rollupRefusals: (rollups?.refused ?? []).map((r) => ({
         reason: r.tier === "unservable" ? r.refused.reason : r.code,
         sourceName: r.sourceName,
      })),
      materializePlans: Object.fromEntries(
         Object.values(materializePlans).map((p) => [p.sourceName, p]),
      ),
      materializeRefusals,
      setClock(at) {
         if (!pinned) throw new Error("the scenario's clock is not pinned");
         pinned.clock = at;
         if (pinnedDest) pinnedDest.clock = at;
      },
      async observeDatabaseColumns() {
         // Each entry with what its build captured and its connection, as a
         // run's manifest entry carries them.
         const all = Object.fromEntries(
            Object.entries(databaseEntries).map(([id, e]) => [
               id,
               { ...e, ...databaseServeEntries[id] },
            ]),
         );
         const observed = await observedDatabaseColumns({
            entries: all,
            connectionNameOf: (id) => all[id]?.connectionName ?? "duckdb",
            connection: async (name) => connections.get(name) ?? duckdb,
         });
         const applied = applyObservedColumns({
            entries: all,
            bindings,
            observed,
         });
         bindings.splice(0, bindings.length, ...applied.bindings);
         for (const id of Object.keys(databaseEntries)) {
            const kept = applied.entries[id];
            if (!kept) {
               delete databaseEntries[id];
               continue;
            }
            // A substituted table whose columns moved: read through a typed
            // source over what it holds now, its left-out columns declined
            // per query.
            const { heldRead, leftOutColumns } = kept;
            Object.assign(databaseEntries[id], {
               ...(heldRead ? { heldRead } : {}),
               ...(leftOutColumns ? { leftOutColumns } : {}),
            });
         }
         return {
            unread: applied.unread,
            incompatible: applied.incompatible,
         };
      },
      async storedSQL(sql) {
         const text = sql((sourceName) => {
            const table = physicalNames.get(sourceName);
            if (!table) throw new Error(`no stored table for ${sourceName}`);
            return `${DESTINATION}.${table}`;
         });
         return (await dest.runSQL(text)).rows as Row[];
      },
      setBindings(next) {
         model.setServeBindings(next);
         manifestOn = next.length > 0 || next === bindings;
      },
      rollupTables: Object.fromEntries(
         rollupPlanned.map(([, p]) => [
            p.name,
            databaseEntries[p.sourceEntityId]?.tableName ?? "",
         ]),
      ),
      runAsIs: runOnce,
      async servedFieldNotes(source, field) {
         model.setServeBindings(bindings);
         const servedCopy = (
            model as unknown as {
               servedCopy: { compiledModelDef(): Promise<unknown> };
            }
         ).servedCopy;
         const servedDef = (await servedCopy.compiledModelDef()) as {
            contents?: Record<
               string,
               {
                  fields?: {
                     name?: string;
                     as?: string;
                     annotations?: { notes?: { text: string }[] };
                     annotation?: { notes?: { text: string }[] };
                  }[];
               }
            >;
         };
         const f = servedDef?.contents?.[source]?.fields?.find(
            // `as` first: a renamed field keeps its old `name`.
            (x) => (x.as ?? x.name) === field,
         );
         return ((f?.annotations ?? f?.annotation)?.notes ?? []).map((n) =>
            n.text.trim(),
         );
      },
      servedCopy() {
         model.setServeBindings(bindings);
         return (model as unknown as { servedCopy: ServedCopyServe })
            .servedCopy;
      },
      async servedCopyProblems() {
         model.setServeBindings(bindings);
         await model.prepareServedCopy();
         // By name and reason: a problem's sourceID (what a caller keys on)
         // carries the scenario's temporary path.
         return model
            .servedCopyProblems()
            .map(({ sourceID: _sourceID, ...problem }) => problem);
      },
      typeMismatches() {
         model.setServeBindings(bindings);
         return model.storedColumnTypeMismatches();
      },
      async run(query: R4Query): Promise<R4Run> {
         model.setServeBindings([]);
         manifestOn = false;
         const live = await runOnce(query.malloy, query.givens);
         model.setServeBindings(bindings);
         manifestOn = true;
         const served = await runOnce(query.malloy, query.givens).catch(
            (err: unknown) => {
               recordStrictCase({
                  harness: "r4",
                  malloy: query.malloy,
                  ...(query.givens ? { givens: query.givens } : {}),
                  live: live.rows,
                  servedError: err instanceof Error ? err.message : String(err),
               });
               throw err;
            },
         );
         if (!laneRecorded) {
            // The first served run compiled the served copy: record its lane.
            laneRecorded = true;
            await model.recordScopeFactsOver();
         }
         const truth = query.truthSql
            ? ((await duckdb.runSQL(query.truthSql, { rowLimit: 10_000 }))
                 .rows as Row[])
            : undefined;
         recordStrictCase({
            harness: "r4",
            malloy: query.malloy,
            ...(query.givens ? { givens: query.givens } : {}),
            live: live.rows,
            served: served.rows,
            servedFrom: served.servedFrom,
            servedBy: served.path?.servedBy,
            declines: declinesOf(served.path?.considered),
         });
         return {
            malloy: query.malloy,
            live: live.rows,
            served: served.rows,
            liveFields: live.fields,
            servedFields: served.fields,
            liveSchema: live.schema,
            servedSchema: served.schema,
            // Under the exploratory database switch a served-copy answer
            // from a database table reports no storage hit; read it as the
            // `storage=` scenario's would, so the run shows what else differs.
            servedFrom:
               exploringDatabase &&
               served.servedFrom === null &&
               served.path?.servedBy?.via === "served_copy"
                  ? "storage"
                  : served.servedFrom,
            servedBy: served.path?.servedBy,
            ...(served.path?.servedBy?.via
               ? { servedVia: served.path.servedBy.via }
               : {}),
            ...(truth ? { truth } : {}),
         };
      },
   };
}

/**
 * A build-time schema capture, read as failed under strict mode (as a
 * Postgres capture fails on an unqualified name), so the bind takes its
 * fallback; the capture itself otherwise.
 */
async function strictCapture<A, R>(
   capture: (args: A) => Promise<R | undefined>,
   args: A,
): Promise<R | undefined> {
   return STRICT_ORIGIN ? undefined : capture(args);
}

/**
 * Which planned sources the database tier admits, by sourceID, from the
 * package's own build plan over the scenario's model files: a source is
 * eligible when the plan's database eligibility lists its content address.
 * A plan that does not compile throws, so a scenario never binds on a
 * guess.
 */
async function databaseEligibilityOf(
   needed: boolean,
   scenario: {
      dir: string;
      files: string[];
      connections: Map<string, Connection>;
   },
): Promise<(sourceID: string) => boolean> {
   if (!needed) return () => false;
   const config = new MalloyConfig({ connections: {} });
   const [first] = scenario.connections.keys();
   config.wrapConnections(
      () => new FixedConnectionMap(scenario.connections, first),
   );
   const outcome = await computePackageBuildPlan({
      getModelPaths: () => scenario.files.filter((f) => f.endsWith(".malloy")),
      getPackagePath: () => scenario.dir,
      getMalloyConfig: () => config,
      getMaterializationConfig: () => null,
      getPackageMetadata: () => ({}),
      getVersionId: () => undefined,
      getMalloyConnection: async (name) => {
         const c = scenario.connections.get(name);
         if (!c) throw new Error(`no connection ${name}`);
         return c;
      },
   });
   const eligible = outcome.databaseSourceEligibility.eligibleEntityIds;
   const sources = outcome.plan?.sources ?? {};
   return (sourceID) => eligible.has(sources[sourceID]?.sourceEntityId ?? "");
}

/**
 * Whether a run over a pair table (`inline=` on a join_many) was served by the
 * served copy, as it should be. Since Malloy 0.0.438 (malloydata/malloy#3208)
 * live counts a parent with no joined row as none, which the pair table's
 * null-extended row for that parent cannot be told apart from by the record
 * alone. The served copy re-declares a measure that counts through the path
 * over the rows where the leaf's stored key is not null, so such a measure is
 * served (known limitation 40, narrowed); a count written in the query
 * (`segments.count()`), or in a view or measure the served copy cannot
 * re-declare (named in `live`), is answered live. Rows are compared by the
 * caller.
 */
export function expectPairServedVia(
   run: R4Run,
   live: readonly string[],
   servedHere = true,
): void {
   const malloy = run.malloy ?? "";
   const countsThroughPath =
      /\.count\(\)/.test(malloy) ||
      live.some((n) => new RegExp(`\\b${n}\\b`).test(malloy));
   expect(run.servedVia).toBe(
      servedHere && !countsThroughPath ? "served_copy" : undefined,
   );
}

/**
 * Each field of a result's wire schema named `name`, at any depth (a
 * nest's included), with each compile's own `reference_id` left out: a
 * fresh id per compile, so two live runs differ in it too.
 */
export function columnsNamed(schema: unknown[], name: string): unknown[] {
   const out: unknown[] = [];
   const visit = (node: unknown): void => {
      if (Array.isArray(node)) return node.forEach(visit);
      if (node === null || typeof node !== "object") return;
      if ((node as { name?: unknown }).name === name) out.push(node);
      Object.values(node).forEach(visit);
   };
   visit(schema);
   return JSON.parse(
      JSON.stringify(out).replace(
         /reference_id = \\"[0-9a-f-]+\\"/g,
         "reference_id = <id>",
      ),
   );
}

/**
 * The served answer's column `name` carries live's annotations, wherever it
 * appears: the author's notes and render tags, and the `#(malloy)` drill
 * metadata. Only the annotations: a number column read from a storage
 * destination comes back without live's `subtype` (`decimal`, `integer`),
 * an older difference of any stored number column.
 */
export function expectLiveColumn(run: R4Run, name: string): void {
   const annotationsOf = (schema: unknown[]) =>
      columnsNamed(schema, name).map(
         (c) => (c as { annotations?: unknown }).annotations,
      );
   const live = annotationsOf(run.liveSchema);
   expect(live.length).toBeGreaterThan(0);
   expect(annotationsOf(run.servedSchema)).toEqual(live);
}

/**
 * One test: the served copy over `fixture()` compiled and re-rooted every
 * source, so it reports no problem. A thunk, since the fixture is built in a
 * `beforeAll` after the test is declared.
 */
export function itLeavesNoServedCopyProblem(
   fixture: () => Pick<R4Fixture, "servedCopyProblems">,
): void {
   it("leaves no problem on the served copy", async () => {
      expect(await fixture().servedCopyProblems()).toEqual([]);
   });
}
