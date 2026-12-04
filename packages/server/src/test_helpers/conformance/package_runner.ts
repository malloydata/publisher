// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The package-case runner: a synthetic package (or a real package snapshot)
 * goes through the real production path (Environment, Package.create, the
 * package's own build plan, its database manifest bind and its `storage=`
 * bind), and every query runs live first, then served with the materialize
 * switch off and on ({@link runPackageCase}). Three reporters read what it
 * produces, each comparing through `answer_difference.ts`:
 *
 * - R4 rows: the conformance fixture (tests/component/r4/conformance*)
 *   compares each served answer with live, row by row;
 * - conformance verdicts: the v1 cutover's conformance runner
 *   (`v1_cutover_runner.ts`, plan question 15), whose entry point and output
 *   columns Credible's private CI reads;
 * - golden capture: the materialization goldens
 *   (tests/component/materialization_goldens/package_case.ts).
 *
 * The R4 model harness (tests/component/r4/harness.ts) drives one Model with bindings it
 * derives itself; this one lets the package derive them, so it sees what a
 * served package sees: bindings across models, a joined source declared in
 * another file, two models declaring one name, and the serve verdicts.
 *
 * Strict-origin mode (`PUBLISHER_TEST_STRICT_ORIGIN=1`, off by default;
 * strict_origin.ts has the contract): a synthetic `duckdb` fixture's models
 * are read from an environment DuckDB connection ({@link STRICT_ORIGIN_NAME})
 * whose `setupSQL` sets `default_collation='nocase'`, as a `parquet` fixture
 * reads its origin; the lake stays byte-exact; no native schema is captured;
 * and each query answered before the bind is paired with its answer after it
 * and recorded. A copied package directory, or a `parquet` fixture, keeps its
 * own origin.
 */

import { capturedNativeSchema } from "../../service/materialization/run/database_native_types";
import {
   pairLeafKeyChecksOf,
   runKeyCheck,
} from "../../service/materialization/run/inline_uniqueness";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   hardCloseOutcome,
   hardCloseWhenIdle,
} from "../../service/duckdb_hard_close";
import type { ColumnContract } from "../../service/materialization/domain/column_contract";
import {
   FixedConnectionMap,
   type GivenValue,
   MalloyConfig,
} from "@malloydata/malloy";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { unrecordedAudit } from "../../service/access_record";
import {
   __setPackageLoadPoolFactoryForTests,
   __setPackageLoadPoolForTests,
   getPackageLoadWorkerCount,
   PackageLoadPool,
} from "../../package_load/package_load_pool";
import { Settings } from "../../settings/settings";
import { Environment } from "../../service/environment";
import { parsePackageName } from "../../service/identity";
import { QueryPrivileges } from "../../service/model_query_request";
import type { Package } from "../../service/package";
import { installSettings } from "../settings_env";
import { readableTableName } from "../../service/materialization/domain/table_name";
import {
   columnOriginsOf,
   type UpstreamSchemaReadings,
   type UpstreamTableSchema,
   upstreamTableKey,
   upstreamTypesOf,
} from "../../service/materialization/domain/upstream_schemas";
import { writePackageFiles } from "../temp_package";
import {
   sharedTables,
   tierGateInputs,
} from "../../service/materialization/plan/eligibility_collect";
import {
   assertNoUnboundParameter,
   assertPlacementNamed,
   assertTierEligible,
} from "../../service/materialization/plan/materialization_eligibility";
import { compilePackageBuildPlan } from "../../service/materialization/plan/build_plan_compile";
import type { FinishedBuildPlan } from "../../service/materialization/plan/build_plan";
import {
   type BuildCastOptions,
   castToDeclaredTypes,
   type DeclaredColumn,
   declaredColumnsOf,
} from "../../service/materialization/stored_column_types";
import { queryTimezoneOf } from "../../service/governance/ir/compiled_model";
import { planModelPersistedViews } from "../../service/materialization/plan/persisted_view";
import { SourceMap } from "../../service/materialization/text/source_map";
import {
   captureTableContract,
   liveCollationsOf,
} from "../../service/materialization/run/column_contract_capture";
import { recordConnectionsAsForConformanceHarness } from "../../service/connection_type";
import {
   declaredFreshnessIndex,
   stampDeclaredFreshness,
} from "../../service/materialization/run/freshness_stamp";
import type { ManifestEntry } from "../../service/materialization/domain/types";
import {
   declinesOf,
   recordStrictBind,
   recordStrictCase,
   STRICT_ORIGIN,
   STRICT_ORIGIN_SETUP_SQL,
   STRICT_RECORD,
} from "./strict_origin";

/** Strict-origin mode's origin connection, an environment DuckDB. */
const STRICT_ORIGIN_NAME = "strict";
if (STRICT_ORIGIN) process.env.PUBLISHER_ALLOW_DUCKDB_SETUP_SQL ??= "true";
/** A result row, as `compactResult` carries it. */
export type Row = Record<string, unknown>;

/** `value` with every `reference_id = "…"` (minted per compile) blanked. */
function withoutReferenceIds(value: unknown): unknown {
   if (value === undefined) return value;
   return JSON.parse(
      JSON.stringify(value).replace(/reference_id = \\"[^"\\]*\\"/g, ""),
   );
}

/** The storage destination every `storage=` source in the fixture names. */
export const LAKE = "lake";

/**
 * Where the fixture's tables are written:
 *
 * - `duckdb` (the default): plain DuckDB tables, the destination a plain
 *   `duckdb` file and the origin warehouse;
 * - `parquet`: a DuckLake catalog with row inlining off, as a real build
 *   session writes one (`ducklake_default_data_inlining_row_limit=0`,
 *   materialization_build_session.ts), so every stored row is read back from
 *   Parquet: the `storage=` destination, and the origin's own database for a
 *   database table. Parquet does not keep every type a DuckDB table keeps
 *   (F-13: a `HUGEINT` is written as a `DOUBLE`), which only this mode can
 *   show. The origin is then an operator's environment DuckDB connection
 *   ({@link PARQUET_ORIGIN}) whose `setupSQL` attaches and USEs the DuckLake,
 *   as production configures one; the package sandbox takes no `setupSQL`,
 *   and once locked can load no extension to attach one with.
 */
export type LakeFormat = "duckdb" | "parquet";

/**
 * The origin warehouse of a `parquet` fixture: an environment DuckDB
 * connection, confined to the environment directory, whose `setupSQL`
 * attaches a DuckLake there and USEs it, so a database table is written to,
 * and served from, Parquet. The fixture's models read it in place of the
 * sandbox ({@link onParquetOrigin}).
 */
const PARQUET_ORIGIN = "wh";

/**
 * A fixture model read from {@link PARQUET_ORIGIN} instead of the sandbox: its
 * `duckdb.sql(` / `duckdb.table(` sources, and its package-relative data paths
 * spelled from the environment directory, where the origin's relative reads
 * resolve.
 */
function onParquetOrigin(model: string, origin = PARQUET_ORIGIN): string {
   return model
      .replaceAll("duckdb.sql(", `${origin}.sql(`)
      .replaceAll("duckdb.table(", `${origin}.table(`)
      .replaceAll("'data/", "'pkg/data/");
}

/**
 * A fixture model read from {@link STRICT_ORIGIN_NAME}: as
 * {@link onParquetOrigin}, and every other package-relative data file spelled
 * from the environment directory too.
 */
function onStrictOrigin(model: string): string {
   return onParquetOrigin(model, STRICT_ORIGIN_NAME).replace(
      /'(?!pkg\/|\/)([\w.-]+(?:\/[\w.-]+)*\.(?:csv|tsv|parquet|json|jsonl))'/g,
      "'pkg/$1'",
   );
}

/** The SQL that points a session at a DuckLake catalog under `dir`, every row in Parquet. */
function parquetLakeSQL(dir: string, alias: string): string {
   const q = (p: string) => p.replace(/'/g, "''");
   return [
      "SET ducklake_default_data_inlining_row_limit = 0",
      `ATTACH IF NOT EXISTS 'ducklake:${q(path.join(dir, `${alias}.ducklake`))}' AS ${alias} (DATA_PATH '${q(path.join(dir, `${alias}_data`))}/')`,
      `USE ${alias}`,
   ].join(";\n");
}

/** A served field as the wire carries it: name, kind, type (timeframe included) and annotations. */
export interface WireField {
   name: string;
   /** `dimension` or `measure`, as Malloy's result schema reports it. */
   kind?: string;
   type: unknown;
   annotations: string[];
}

/** One query's answer. */
export interface Answer {
   rows: Row[];
   fields: WireField[];
   servedFrom: string | null;
   /** `materialized`, `rollup` or `live`, from the path report. */
   servedBy: string;
   /** `served_copy` when the served copy on `virtual` answered. */
   via?: string;
   /** The table that answered, as the path report's `servedBy` names it. */
   tableId?: string;
   /** The view leg's skip, when it considered the query and declined it. */
   viewSkip?: { reason?: string; detail?: string };
   /** The served copy's skip, when it considered the query and declined it. */
   servedSkip?: { reason?: string; detail?: string };
   /** Strict-origin mode only: every leg the router skipped, with its reason. */
   declines?: unknown[];
}

/** What querying a package produced: an answer, or the error it threw. */
export type Outcome = { answer: Answer } | { error: string };

/**
 * The columns a fixture declares its expectations under. Materialization v2
 * has no off position, so every one is served the same way: through the
 * served copy, the rollup and view legs, or live.
 */
export type Switch = "off" | "on" | "cutover";

function settingsFor(env: Record<string, string> = {}) {
   return {
      env: {
         ...env,
      },
   };
}

/**
 * Install the fixture's settings with the switches as given. The router reads
 * them per query, so a loaded package can be queried every way; the v1
 * cutover's bindings are pushed at bind, so a fixture queried under
 * `cutover` is rebound first ({@link LoadedFixture.rebind}).
 */
export function withSwitch(
   _materialize: Switch,
   /** Settings of the fixture's own, over the switch's. */
   env: Record<string, string> = {},
): () => void {
   return installSettings(settingsFor(env)).restore;
}

/**
 * Pools kept for the rest of the run, one per set of settings a pool was made
 * under. Reusing them, rather than spawning a worker per case, keeps a run's
 * worker count down, which makes the run faster. Under Bun 1.3, which kept most
 * of a stopped worker's memory, it also kept Windows CI from running out of
 * memory; Bun 1.4.4 returns that memory.
 */
const poolsBySettings = new Map<string, PackageLoadPool>();

/**
 * The pool for the settings in force now. Called at the first load after
 * {@link freshLoadPool}, so a caller may switch settings before or after it.
 * A pool's worker count, timeouts and cache size are fixed when it is made,
 * and its worker reads the rest at spawn, so the whole settings snapshot is
 * the key.
 */
function poolForCurrentSettings(): PackageLoadPool {
   const key = JSON.stringify(Settings.current().toWorkerData());
   const kept = poolsBySettings.get(key);
   // Another spec may have shut it down through __setPackageLoadPoolForTests.
   if (kept && !kept.isShutDownForTests) return kept;
   const pool = new PackageLoadPool(getPackageLoadWorkerCount());
   poolsBySettings.set(key, pool);
   return pool;
}

/**
 * Drop the current package-load pool, so the next load runs in a pool made
 * under the settings installed then. A worker reads its settings once, at
 * spawn, and the build plan (with `#(materialize)` in it or not) is computed
 * in the worker: a pool made under other settings would plan with those.
 */
export async function freshLoadPool(): Promise<void> {
   __setPackageLoadPoolFactoryForTests(poolForCurrentSettings);
   await __setPackageLoadPoolForTests(null, new Set(poolsBySettings.values()));
}

/** A package loaded, built and bound; queries run against it. */
export interface LoadedFixture {
   pkg: Package;
   /** Load problems: the package's warnings, by code and subject. */
   warnings: { code?: string; subject?: string; message?: string }[];
   /** Each planned source's serve verdict after the bind, `name:verdict[:reason]`. */
   verdicts: string[];
   /**
    * Each materialized source whose verdict after the bind neither serves
    * nor names why: one the build made a table for and the bind never bound,
    * a `live` verdict with no reason, or a model that leaves it for no named
    * reason (`not_rerooted`, a Publisher defect). Conservation holds when it
    * is empty.
    */
   unnamedVerdicts: string[];
   /** The plan's sources that were built, by name and tier. */
   built: { name: string; tier: "storage" | "database" }[];
   /** The table each built content address was written to, by sourceEntityId. */
   tables: Record<string, string>;
   /** Problems building a planned source, by name. */
   buildErrors: Record<string, string>;
   /** The `storage=` manifest entries the build bound, by sourceEntityId. */
   stored: Record<string, Record<string, unknown>>;
   /**
    * Bind the built tables again under the settings installed now, and settle
    * every model's served copy: the bindings a switch read at bind (the v1
    * cutover's database tables) follow it. The database tables are always
    * bound as a server binds them, read as their warehouse holds them now
    * (`readDatabaseColumns`), so a table altered after its build is bound
    * with its drift; `observe` is accepted and changes nothing.
    */
   rebind(options?: { observe?: boolean }): Promise<void>;
   run(
      modelPath: string,
      query: string,
      givens?: Record<string, GivenValue>,
   ): Promise<Outcome>;
   dispose(): Promise<void>;
}

/** How {@link loadFixture}'s `bind` builds the plan. */
export interface BindOptions {
   /**
    * Build the `#(rollup)` and `#@ preaggregate` rollups too (default
    * false: most callers serve no rollup, so they build none).
    */
   includeRollups?: boolean;
   /**
    * Store each `storage=` table as the warehouse returned it, uncast, as a
    * build stores it when it declines a cast (a `date` under a query time
    * zone) or a cast fails and it retries without them (default false: cast
    * to the declared types, as a build does).
    */
   storeUncast?: boolean;
   /**
    * Capture no database table's native types, as a build whose catalog
    * read failed records none (default false; always under strict mode).
    */
   captureNoNativeSchema?: boolean;
}

/**
 * Write `files` as a package under a fresh environment, load it, and return a
 * handle that can build and bind it (`bind`) and query it. Queries before
 * `bind` are live; after it, served.
 */
export async function loadFixture(
   /**
    * The package: its files by relative path (the fixture's synthetic
    * packages), or a directory to copy (a real package snapshot).
    */
   files: Record<string, string> | { packageDir: string },
   /** Where the tables are written (default `duckdb`). */
   options: {
      lake?: LakeFormat;
      /**
       * Environment connections beside the package sandbox, as an operator
       * configures them (a DuckDB one may carry `setupSQL`, which runs before
       * its configuration is locked). Each is a warehouse to the plan, as the
       * sandbox is.
       */
      connections?: { name: string; type: string; [k: string]: unknown }[];
   } = {},
): Promise<{
   run: LoadedFixture["run"];
   bind(options?: BindOptions): Promise<LoadedFixture>;
   dispose(): Promise<void>;
   /** The loaded package, before any bind. */
   pkg: Package;
   /** The temporary directory the environment and the lake live in. */
   root: string;
   /** The storage destination the `storage=` tables are built in. */
   readonly lake: DuckDBConnection;
   /**
    * Reopen the destination (a `duckdb` fixture's) with `setupSQL` as its
    * configuration, which every session it opens runs, as an operator's
    * changed destination configuration does after a restart; undefined
    * restores none. The served copy and every bind read it from then on.
    */
   reconfigureLake(setupSQL: string | undefined): Promise<void>;
   /**
    * The connection the fixture's models read and its database tables are
    * built on: `duckdb` (the sandbox), or the origin a `parquet` fixture or
    * strict-origin mode moves them to.
    */
   origin: string;
}> {
   const root = fs.mkdtempSync(path.join(os.tmpdir(), "publisher-conform-"));
   const envPath = path.join(root, "env");
   fs.mkdirSync(envPath, { recursive: true });
   const format = options.lake ?? "duckdb";
   const strict =
      STRICT_ORIGIN && format === "duckdb" && !("packageDir" in files);
   if ("packageDir" in files && typeof files.packageDir === "string") {
      if (format === "parquet") {
         throw new Error(
            "a parquet fixture rewrites its models onto its origin warehouse, which a copied package directory cannot take",
         );
      }
      fs.cpSync(files.packageDir, path.join(envPath, "pkg"), {
         recursive: true,
      });
   } else {
      writePackageFiles(
         path.join(envPath, "pkg"),
         format === "parquet"
            ? Object.fromEntries(
                 Object.entries(files as Record<string, string>).map(
                    ([file, text]) => [
                       file,
                       file.endsWith(".malloy") ? onParquetOrigin(text) : text,
                    ],
                 ),
              )
            : strict
              ? Object.fromEntries(
                   Object.entries(files as Record<string, string>).map(
                      ([file, text]) => [
                         file,
                         file.endsWith(".malloy") ? onStrictOrigin(text) : text,
                      ],
                   ),
                )
              : (files as Record<string, string>),
         { manifest: { name: "pkg", description: "conformance fixture" } },
      );
   }
   // Inside the environment directory, the only place an environment
   // connection's setupSQL reaches (duckdb_lockdown.ts).
   const connections = [
      ...(options.connections ?? []),
      ...(format === "parquet"
         ? [
              {
                 name: PARQUET_ORIGIN,
                 type: "duckdb",
                 duckdbConnection: {
                    setupSQL: parquetLakeSQL(envPath, "origin_parquet"),
                 },
              },
           ]
         : []),
      ...(strict
         ? [
              {
                 name: STRICT_ORIGIN_NAME,
                 type: "duckdb",
                 duckdbConnection: { setupSQL: STRICT_ORIGIN_SETUP_SQL },
              },
           ]
         : []),
   ];
   const lakePath = path.join(root, `${LAKE}.duckdb`);
   let lake =
      format === "parquet"
         ? // The catalog is attached under the destination's name, which a
           // served read qualifies its table with.
           new DuckDBConnection({
              name: LAKE,
              databasePath: ":memory:",
              setupSQL: parquetLakeSQL(root, LAKE),
           })
         : new DuckDBConnection(LAKE, lakePath);
   let env: Environment | undefined;
   let releaseSandbox = (): void => {};
   const dispose = async () => {
      releaseSandbox();
      await env?.closeAllConnections().catch(() => {});
      await lake.close().catch(() => {});
      fs.rmSync(root, { recursive: true, force: true });
   };
   let pkg: Package;
   try {
      // `buildAll` builds a `storage=` table from the sandbox by hand, through
      // Parquet, which no real build can, so while the fixture lives its
      // sandbox stands in for a warehouse the plan's `storage=` gate admits.
      releaseSandbox = recordConnectionsAsForConformanceHarness({
         duckdb: "postgres",
         ...Object.fromEntries(connections.map((c) => [c.name, "postgres"])),
      });
      env = await Environment.create("conform", envPath, connections as never);
      await env.addPackage("pkg");
      pkg = await env.getPackage(parsePackageName("pkg"), false);
   } catch (error) {
      await dispose();
      throw error;
   }
   const wireLake = () => {
      const lakeConfig = new MalloyConfig({ connections: {} });
      lakeConfig.wrapConnections(
         () => new FixedConnectionMap(new Map([[LAKE, lake]]), LAKE),
      );
      pkg.materialization().setServeDestinationConfig(() => lakeConfig);
   };
   wireLake();
   // The plan a self-instructed run compiles, whose tier gate `buildAll`
   // applies before it builds a table by hand, as a run does. Compiled once
   // per wire plan, here at load, so a bind compiles nothing of its own (the
   // goldens record what a bind and a serve generate), and again only when
   // the package's plan has changed since.
   let runPlanCache:
      | { key: unknown; compiled: Promise<FinishedBuildPlan> }
      | undefined;
   const runPlan = (): Promise<FinishedBuildPlan> => {
      const key = pkg.getBuildPlan();
      if (runPlanCache?.key !== key) {
         runPlanCache = { key, compiled: compilePackageBuildPlan(pkg) };
      }
      return runPlanCache.compiled;
   };
   // A plan that fails to compile here fails the bind that reads it, not the
   // load.
   await runPlan().catch(() => undefined);
   const reconfigureLake = async (setupSQL: string | undefined) => {
      if (format !== "duckdb") {
         throw new Error("only a duckdb fixture's destination is reopened");
      }
      await releaseLakeFile(lake);
      lake = new DuckDBConnection({
         name: LAKE,
         databasePath: lakePath,
         ...(setupSQL !== undefined ? { setupSQL } : {}),
      });
      wireLake();
   };
   // The environment configures no destinations of its own (the lake is wired
   // straight to the package above), so its deployment facts would call `lake`
   // unconfigured and every unbuilt `storage=` source `destination_missing`
   // (P13). Report what this fixture actually wires.
   pkg.materialization().setDeploymentFacts({
      destinationNames: () => [LAKE],
      connectionCanHoldTable: () => undefined,
   });

   // Strict mode: each query's answer before the bind, to pair with after.
   let bound = false;
   const liveAnswers = new Map<string, Outcome>();
   const run: LoadedFixture["run"] = async (modelPath, query, givens) => {
      const outcome = await runOne(modelPath, query, givens);
      if (STRICT_RECORD) {
         const key = JSON.stringify(
            [modelPath, query, givens ?? null],
            (_k, v) => (typeof v === "bigint" ? `${v}n` : (v as unknown)),
         );
         if (!bound) {
            liveAnswers.set(key, outcome);
         } else {
            const live = liveAnswers.get(key);
            recordStrictCase({
               harness: "package",
               model: modelPath,
               malloy: query,
               ...(givens ? { givens } : {}),
               ...(live && "answer" in live ? { live: live.answer.rows } : {}),
               ...(live && "error" in live ? { liveError: live.error } : {}),
               ...("answer" in outcome
                  ? {
                       served: outcome.answer.rows,
                       servedFrom: outcome.answer.servedFrom,
                       servedBy: outcome.answer.servedBy,
                       declines: outcome.answer.declines,
                    }
                  : { servedError: outcome.error }),
            });
         }
      }
      return outcome;
   };
   const runOne: LoadedFixture["run"] = async (modelPath, query, givens) => {
      const model = pkg.getModel(modelPath);
      if (!model) return { error: `${modelPath} did not load` };
      try {
         const result = await model.runQuery(
            unrecordedAudit(),
            { query, ...(givens ? { givens } : {}) } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
         return {
            answer: {
               rows: result.compactResult as unknown as Row[],
               fields: (result.result?.schema?.fields ?? []).map((f) => ({
                  name: f.name,
                  kind: (f as { kind?: string }).kind,
                  // A nest's fields carry annotations too, with the same
                  // per-compile reference id.
                  type: withoutReferenceIds((f as { type?: unknown }).type),
                  annotations: (
                     (f as { annotations?: { value: string }[] }).annotations ??
                     []
                  ).map((a) =>
                     // A reference id is minted per compile, live or served.
                     a.value.trim().replace(/reference_id = "[^"]*"/g, ""),
                  ),
               })),
               servedFrom: result.servedFrom ?? null,
               servedBy: result.path?.servedBy?.kind ?? "live",
               ...(result.path?.servedBy?.via
                  ? { via: result.path.servedBy.via }
                  : {}),
               ...(result.path?.servedBy?.tableId
                  ? { tableId: result.path.servedBy.tableId }
                  : {}),
               ...skipOf("view", result.path?.considered),
               ...skipOf("materialized", result.path?.considered),
               ...(STRICT_RECORD
                  ? { declines: declinesOf(result.path?.considered) }
                  : {}),
            },
         };
      } catch (error) {
         return {
            error: error instanceof Error ? error.message : String(error),
         };
      }
   };

   return {
      run,
      dispose,
      pkg,
      root,
      get lake() {
         return lake;
      },
      reconfigureLake,
      origin: strict
         ? STRICT_ORIGIN_NAME
         : format === "parquet"
           ? PARQUET_ORIGIN
           : "duckdb",
      async bind(options: BindOptions = {}) {
         const { built, buildErrors, database, stored } = await buildAll(
            pkg,
            lake,
            runPlan,
            options,
         );
         bound = true;
         // The served copy compiles at bind, asynchronously; settle it so its
         // warnings and its first answer are not a race.
         const settle = async () => {
            for (const modelPath of pkg.getModelPaths()) {
               await pkg.getModel(modelPath)?.prepareServedCopy();
            }
         };
         await settle();
         const tables: Record<string, string> = {};
         for (const [id, e] of Object.entries(database)) {
            tables[id] = String(e.tableName);
         }
         for (const [id, e] of Object.entries(stored)) {
            tables[id] = String(e.physicalTableName);
         }
         const verdictsOf = () =>
            pkg
               .materialization()
               .serveVerdicts()
               .filter((v) => v.origin !== "rollup")
               .map(
                  (v) =>
                     `${v.sourceName}:${v.verdict}${v.reason ? `:${v.reason}` : ""}`,
               );
         const unnamedVerdictsOf = () => {
            const verdicts = pkg.materialization().serveVerdicts();
            // A source the build made a table for and the bind never bound.
            const unbound = built
               .filter((b) =>
                  verdicts.some(
                     (v) =>
                        v.sourceName === b.name &&
                        v.tier === b.tier &&
                        v.verdict === "awaiting_build",
                  ),
               )
               .map((b) => `${b.name}: built on ${b.tier}, never bound`);
            const unnamed = verdicts
               .filter((v) => v.verdict !== "awaiting_build")
               .flatMap((v) => [
                  ...(v.verdict === "live" && !v.reason
                     ? [`${v.sourceName}: live, for no reason`]
                     : []),
                  ...(v.notServedIn ?? [])
                     .filter(
                        (n) =>
                           n.reasons.length === 0 ||
                           n.reasons.includes("not_rerooted"),
                     )
                     .map(
                        (n) =>
                           `${v.sourceName}: left as written in ${n.model}, for no named reason`,
                     ),
               ]);
            return [...unbound, ...unnamed];
         };
         const warningsOf = () =>
            (pkg.getPackageMetadata().warnings ?? []).map((w) => ({
               code: (w as { code?: string }).code,
               subject: (w as { subject?: string }).subject,
               message: (w as { message?: string }).message,
            }));
         recordStrictBind({
            verdicts: verdictsOf(),
            buildErrors,
            warnings: warningsOf(),
         });
         return {
            pkg,
            built,
            tables,
            buildErrors,
            stored,
            async rebind(_options: { observe?: boolean } = {}) {
               // Empty first, so the package derives every binding afresh.
               const mz = pkg.materialization();
               await mz.bindCompiled({ database: {} });
               // As the server rebinds (environment.ts): with the column
               // reads it binds with, each table held to its contract, and
               // the served copy compiled in the bind's commit.
               await mz.bindCompiled({
                  database: database as never,
                  observed: await mz.readDatabaseColumns(database as never),
               });
               await mz.bindCompiled({
                  storage: stored as never,
                  storageObserved: await mz.readStorageColumns(stored as never),
               });
               await settle();
            },
            warnings: warningsOf(),
            verdicts: verdictsOf(),
            unnamedVerdicts: unnamedVerdictsOf(),
            run,
            dispose,
         };
      },
   };
}

/**
 * Close `connection` and release its database file before this returns.
 * db-duckdb's `close()` only drops a refcount: the native connection keeps
 * the instance, and with it the file, open until a GC. POSIX locks are per
 * process, so a reopen of the same file in this process works anyway; on
 * Windows the open handle refuses it ("The process cannot access the file
 * because it is being used by another process"), and the reopened
 * destination fails every read. So the handle is disconnected
 * (duckdb_hard_close.ts), as Publisher retires its own connections, and a
 * close that cannot release it fails here, on every platform.
 */
async function releaseLakeFile(connection: DuckDBConnection): Promise<void> {
   await connection.close();
   hardCloseWhenIdle(connection);
   const deadline = Date.now() + 10_000;
   while (hardCloseOutcome(connection) === "deferred") {
      if (Date.now() > deadline) break;
      await Bun.sleep(10);
   }
   const outcome = hardCloseOutcome(connection);
   if (outcome !== "disconnected") {
      throw new Error(
         `the lake's DuckDB file was not released before its reopen (hard close: ${outcome})`,
      );
   }
}

/**
 * An instant after `at` that has already passed when this returns (it waits
 * at most about 1.5 s), as a naive UTC timestamp to the second: the time a
 * moving row is set to so the clock has passed it. Being after `at` (a
 * build's end), it also sorts after any `now` a build froze, so a table
 * that froze `now` at its build still leaves the row out.
 */
export async function anInstantPassedSince(at: number): Promise<string> {
   const instant = Math.floor(at / 1000) * 1000 + 1000;
   const wait = instant + 500 - Date.now();
   if (wait > 0) await Bun.sleep(wait);
   return new Date(instant).toISOString().replace("T", " ").slice(0, 19);
}

/**
 * Run `UPDATE <table> SET <set> WHERE <where>` on every table the fixture's
 * lake and origin warehouse hold that has each of `columns` and a row
 * `where` matches: the stored copies of a row, rewritten in place. With the row's data file rewritten
 * the same way, it stands in for time passing over a row whose timestamp
 * moves from after `now` to before it: every table that holds the row reads
 * it as the clock would leave it, live reads the file as it is now, and a
 * table that left the row out at its build still leaves it out. Returns
 * the tables it changed rows in.
 */
export async function updateStoredRows(
   loader: Pick<
      Awaited<ReturnType<typeof loadFixture>>,
      "lake" | "origin" | "pkg"
   >,
   change: { set: string; where: string; columns: readonly string[] },
): Promise<string[]> {
   const updated: string[] = [];
   const origin = (await loader.pkg.getMalloyConnection(
      loader.origin,
   )) as DuckDBConnection;
   for (const connection of [loader.lake, origin]) {
      const columns = (
         await connection.runSQL(
            "SELECT c.table_catalog, c.table_schema, c.table_name, c.column_name FROM information_schema.columns c JOIN information_schema.tables t USING (table_catalog, table_schema, table_name) WHERE t.table_type = 'BASE TABLE'",
            { rowLimit: 100_000 },
         )
      ).rows as {
         table_catalog: string;
         table_schema: string;
         table_name: string;
         column_name: string;
      }[];
      const byTable = new Map<string, Set<string>>();
      for (const c of columns) {
         const key = [c.table_catalog, c.table_schema, c.table_name]
            .map((p) => `"${p.replace(/"/g, '""')}"`)
            .join(".");
         byTable.set(
            key,
            (byTable.get(key) ?? new Set()).add(c.column_name.toLowerCase()),
         );
      }
      for (const [table, has] of byTable) {
         if (!change.columns.every((c) => has.has(c.toLowerCase()))) continue;
         const matched = (
            await connection.runSQL(
               `SELECT count(*) AS n FROM ${table} WHERE ${change.where}`,
            )
         ).rows as { n: unknown }[];
         if (Number(matched[0]?.n ?? 0) === 0) continue;
         await connection.runSQL(
            `UPDATE ${table} SET ${change.set} WHERE ${change.where}`,
         );
         updated.push(table);
      }
   }
   return updated;
}

/** One query a package case runs: in a model of the package, with its givens. */
export interface CaseQuery {
   model: string;
   malloy: string;
   givens?: Record<string, GivenValue>;
}

/** The package could not be loaded; `cause` is what loading threw. */
export class PackageCaseLoadError extends Error {
   constructor(readonly cause: unknown) {
      super(cause instanceof Error ? cause.message : String(cause));
   }
}

/** How {@link runPackageCase} runs one case. */
export interface PackageCase<Q extends CaseQuery, S> {
   /** The package: its files by relative path, or a directory to copy. */
   package: Parameters<typeof loadFixture>[0];
   queries: readonly Q[];
   /**
    * Install the case's settings for the load (`undefined`) or for a served
    * pass under one switch; returns the restore.
    */
   settings: (pass: Switch | undefined) => () => void;
   /**
    * The switches the served queries run under, one pass each, its settings
    * installed in place of the load's; undefined for one pass under the
    * load's settings.
    */
   passes?: readonly Switch[];
   /** Load in a pool made under the case's settings, and drop it after. */
   freshPool: boolean;
   bindOptions?: BindOptions;
   /** After the live answers, before the bind. */
   afterLive?: (
      loader: Awaited<ReturnType<typeof loadFixture>>,
   ) => Promise<void>;
   /** Around the bind (to record what it generates). */
   aroundBind?: (bind: () => Promise<LoadedFixture>) => Promise<LoadedFixture>;
   /** Answer one query served, against its live outcome. */
   serve: (
      fixture: LoadedFixture,
      query: Q,
      live: Outcome,
      pass: Switch | undefined,
   ) => Promise<S>;
}

/** What a package case produced: live outcomes and each pass's served results, by query position. */
export interface PackageCaseRun<S> {
   live: Outcome[];
   fixture: LoadedFixture;
   served: { pass: Switch | undefined; results: S[] }[];
}

/**
 * Run one package case: load the package under the case's settings, answer
 * every query live, bind, then answer every query served in each pass. The
 * package is disposed and the settings restored before it returns. A
 * package that does not load throws {@link PackageCaseLoadError}.
 */
export async function runPackageCase<Q extends CaseQuery, S>(
   c: PackageCase<Q, S>,
): Promise<PackageCaseRun<S>> {
   let restore = c.settings(undefined);
   try {
      if (c.freshPool) await freshLoadPool();
      let loader: Awaited<ReturnType<typeof loadFixture>>;
      try {
         loader = await loadFixture(c.package);
      } catch (error) {
         throw new PackageCaseLoadError(error);
      }
      try {
         // By position: two queries may share a name.
         const live: Outcome[] = [];
         for (const q of c.queries) {
            live.push(await loader.run(q.model, q.malloy, q.givens));
         }
         await c.afterLive?.(loader);
         const bind = () => loader.bind(c.bindOptions);
         const fixture = await (c.aroundBind ? c.aroundBind(bind) : bind());
         const served: PackageCaseRun<S>["served"] = [];
         for (const pass of c.passes ?? [undefined]) {
            let restorePass = () => {};
            if (pass !== undefined) {
               restore();
               restore = () => {};
               restorePass = c.settings(pass);
            }
            try {
               const results: S[] = [];
               for (const [i, q] of c.queries.entries()) {
                  results.push(await c.serve(fixture, q, live[i], pass));
               }
               served.push({ pass, results });
            } finally {
               restorePass();
            }
         }
         return { live, fixture, served };
      } finally {
         await loader.dispose();
      }
   } finally {
      restore();
      if (c.freshPool) await freshLoadPool();
   }
}

/**
 * Build every planned table as a build would, one per content address:
 * in the origin warehouse (the source's connection: the sandbox, or under
 * `parquet` {@link PARQUET_ORIGIN}, already USEing its DuckLake), `storage=`
 * into the lake. A `storage=` table is computed on the origin and copied
 * through Parquet, since the origin reads the package's files by relative
 * path and the lake cannot. Each entry is stamped with its table's declared
 * freshness as a standalone run stamps it (freshness_stamp.ts), anchored at
 * the build's start, so a table past its declared window lapses.
 */
async function buildAll(
   pkg: Package,
   lake: DuckDBConnection,
   /** The plan a self-instructed run compiles, for its tier gate. */
   runPlan: () => Promise<FinishedBuildPlan>,
   options: BindOptions = {},
): Promise<{
   built: LoadedFixture["built"];
   buildErrors: Record<string, string>;
   database: Record<string, Record<string, unknown>>;
   stored: Record<string, Record<string, unknown>>;
}> {
   // Each source is built on its own connection, a DuckDB one: the
   // fixture's, or a real package's snapshot (v1_cutover_runner.ts).
   const warehouseFor = async (connectionName: string | undefined) =>
      (await pkg.getMalloyConnection(
         connectionName ?? "duckdb",
      )) as DuckDBConnection;
   const startedAt = new Date();
   const database: Record<string, Record<string, unknown>> = {};
   const stored: Record<string, Record<string, unknown>> = {};
   const built: LoadedFixture["built"] = [];
   const buildErrors: Record<string, string> = {};
   const seen = new Set<string>();
   // Inside the package: the origin writes the Parquet, and is confined to
   // the package directory (the sandbox) or the environment directory that
   // holds it (an environment connection), duckdb_lockdown.ts.
   const scratch = fs.mkdtempSync(
      path.join(pkg.getPackagePath(), ".conform-build-"),
   );
   // The declaring source first, so a table is recorded under it rather than
   // an extension that inherits its annotation.
   // Rollups only when asked (`#@ preaggregate`, `#(rollup)`), each
   // recorded with its origin, as a build records it.
   const entries = Object.entries(pkg.getBuildPlan()?.sources ?? {})
      .map(([sourceID, e]) => ({ ...e, sourceID }))
      .filter((e) => options.includeRollups || e.origin !== "rollup")
      .sort(
         (a, b) =>
            Number(b.annotationFields?.name === b.name) -
            Number(a.annotationFields?.name === a.name),
      );
   // A pair table's leaf key check, run on the source's connection once its
   // table is written and recorded in its contract, as a build records it
   // (known limitation 40). The package's own plans hold the check's
   // compiled SQL.
   const materializePlans = (
      pkg.materialization() as unknown as {
         plan: { materializePlans: Record<string, unknown> };
      }
   ).plan.materializePlans;
   const withLeafChecks = async (
      contract: ColumnContract,
      sourceID: string,
      warehouse: DuckDBConnection,
   ): Promise<ColumnContract> => {
      const checks = pairLeafKeyChecksOf(
         (materializePlans as Record<string, never>)[sourceID],
      );
      const keys = { ...contract.keys };
      for (const check of checks) {
         const record = await runKeyCheck(check, warehouse);
         if (record) {
            keys[check.contractKey] = { unique: record.unique, level: "leaf" };
         }
      }
      return Object.keys(keys).length > 0 ? { ...contract, keys } : contract;
   };
   try {
      // Sources an author's name= puts on one table are refused by a
      // self-instructed run (only reachable under the collision opt-out), so
      // neither is built: read off the plan the run compiles.
      const shared =
         pkg.materialization().persistenceCollisionWarnings().length > 0
            ? sharedTables(
                 await compilePackageBuildPlan(pkg, undefined, {
                    keepIncrementalUnbuildable: true,
                 }),
              )
            : new Map<string, string>();
      // The plan a run compiles, whose tier gate the run applies.
      const compiled = await runPlan();
      const gateInputs = tierGateInputs(compiled);
      for (const entry of entries) {
         if (seen.has(entry.sourceEntityId)) continue;
         seen.add(entry.sourceEntityId);
         if (shared.has(entry.sourceID)) continue;
         // The name a self-instructed build writes: an author's `name=` as
         // written, else Publisher's readable name, hashed over the source's
         // identity (its declaring model and name), so two sources of one
         // name in two models write two tables, as in a real destination, and
         // a defaulted name never meets an author's. Quoted in DDL; recorded
         // unquoted, as a build records it.
         const plan = (
            materializePlans as Record<string, { nameDefaulted?: true }>
         )[entry.sourceID];
         const declared = plan
            ? !plan.nameDefaulted
            : !!entry.annotationFields?.name?.trim();
         const base = (entry.annotationFields?.name || entry.name).trim();
         const table =
            declared || entry.origin === "rollup"
               ? base
               : readableTableName({
                    identity: {
                       environmentName: "conform",
                       packageName: "pkg",
                       modelPath: entry.modelPath ?? "",
                       sourceName: entry.name,
                    },
                    label: entry.name,
                    dialect: entry.dialect ?? undefined,
                    inDestination: !!entry.annotationFields?.storage,
                 });
         const quoted = `"${table.replace(/"/g, '""')}"`;
         const storage = entry.annotationFields?.storage;
         try {
            // The tier gate a run applies before it builds a source
            // (run_instructions.ts), so a fixture never builds by hand a
            // table production would refuse; a refusal is recorded as the
            // source's build error, and the source answers live.
            const planned = compiled.tables[entry.sourceID]?.source;
            if (!planned) {
               throw new Error(
                  `'${entry.name}' is in the wire plan but not the plan a run compiles`,
               );
            }
            assertPlacementNamed(planned);
            assertNoUnboundParameter(planned);
            assertTierEligible(planned, !!storage, gateInputs);
            const warehouse = await warehouseFor(entry.connectionName);
            if (storage) {
               const file = path.join(
                  scratch,
                  `${entry.sourceEntityId}.parquet`,
               );
               await warehouse.runSQL(
                  `COPY (${entry.sql}) TO '${file.replace(/'/g, "''")}' (FORMAT PARQUET)`,
               );
               const select = `SELECT * FROM read_parquet('${file.replace(/'/g, "''")}')`;
               // Cast to the declared types, as the storage build does.
               const present = new Set(
                  (
                     (
                        await lake.runSQL(`DESCRIBE ${select}`, {
                           rowLimit: 10_000,
                        })
                     ).rows as { column_name: string }[]
                  ).map((r) => r.column_name),
               );
               await lake.runSQL(
                  `CREATE OR REPLACE TABLE ${quoted} AS ${castToDeclaredTypes(
                     select,
                     options.storeUncast
                        ? []
                        : declaredColumnsFor(pkg, entry).filter((c) =>
                             present.has(c.name),
                          ),
                     castOptionsFor(pkg, entry),
                  )}`,
               );
               const described = await lake.runSQL(`DESCRIBE ${quoted}`, {
                  rowLimit: 10_000,
               });
               // Its column contract, read back as a build records it.
               // Each column's gate judged by its origin's warehouse type,
               // as a build judges it from its plan (instructed_build.ts).
               const upstreamTypes = upstreamTypesOf(
                  columnOriginsOf(structFor(pkg, entry)),
                  readingsOf(entry.upstreamSchemas),
               );
               const contract = await captureTableContract({
                  connection: lake,
                  tableName: table,
                  tier: "storage",
                  live: liveCollationsOf(warehouse, entry.sql),
                  ...(upstreamTypes ? { upstreamTypes } : {}),
               });
               stored[entry.sourceEntityId] = {
                  sourceEntityId: entry.sourceEntityId,
                  sourceName: entry.name,
                  physicalTableName: table,
                  connectionName: entry.connectionName,
                  storageDestinationName: storage,
                  realization: "COPY",
                  rowCount: null,
                  ...(entry.origin ? { origin: entry.origin } : {}),
                  schema: (
                     described.rows as {
                        column_name: string;
                        column_type: string;
                     }[]
                  ).map((r) => ({ name: r.column_name, type: r.column_type })),
                  // What the plan read of its upstream tables, as a build
                  // records it on its entry (instructed_build.ts).
                  ...(entry.upstreamSchemas
                     ? { upstreamSchemas: entry.upstreamSchemas }
                     : {}),
                  contract: await withLeafChecks(
                     contract,
                     entry.sourceID,
                     warehouse,
                  ),
               };
               built.push({ name: entry.name, tier: "storage" });
            } else {
               const origin = await warehouseFor(entry.connectionName);
               await origin.runSQL(
                  `CREATE OR REPLACE TABLE ${quoted} AS ${entry.sql}`,
               );
               // The warehouse's own column types, captured as a database
               // build captures them (database_native_types.ts).
               const nativeSchema =
                  STRICT_ORIGIN || options.captureNoNativeSchema
                     ? undefined
                     : await capturedNativeSchema({
                          run: (sql) =>
                             warehouse.runSQL(sql, { rowLimit: 10_000 }),
                          physicalTableName: table,
                          dialect: warehouse.dialectName,
                          sourceName: entry.name,
                       });
               // Its column contract, as a build records it; a fixture whose
               // point is a table with none records none (contract_missing).
               const contract = options.captureNoNativeSchema
                  ? undefined
                  : await captureTableContract({
                       connection: origin,
                       tableName: table,
                       tier: "database",
                    });
               database[entry.sourceEntityId] = {
                  tableName: table,
                  connectionName: entry.connectionName ?? "duckdb",
                  ...(nativeSchema ? { nativeSchema } : {}),
                  ...(contract
                     ? {
                          contract: await withLeafChecks(
                             contract,
                             entry.sourceID,
                             warehouse,
                          ),
                       }
                     : {}),
               };
               built.push({ name: entry.name, tier: "database" });
            }
         } catch (error) {
            buildErrors[entry.name] =
               error instanceof Error ? error.message : String(error);
         }
      }
   } finally {
      fs.rmSync(scratch, { recursive: true, force: true });
   }
   // Every table was built by this run, so none is carried with an anchor of
   // its own.
   const declared = declaredFreshnessIndex(pkg.getBuildPlan());
   const stamp = (entries: Record<string, Record<string, unknown>>) =>
      Object.assign(
         entries,
         stampDeclaredFreshness(
            entries as unknown as Record<string, ManifestEntry>,
            declared,
            new Set(),
            startedAt,
         ),
      );
   stamp(database);
   stamp(stored);
   // As the server binds (environment.ts): with the column reads it binds
   // with, so a stored column the database holds as another type (F-13: a
   // HUGEINT DuckLake keeps as a DOUBLE) is guarded here as it is there, and
   // each bind's commit compiling the served copy and reading what read
   // admission looks up before the next bind starts.
   const mz = pkg.materialization();
   await mz.bindCompiled({
      database: database as never,
      observed: await mz.readDatabaseColumns(database as never),
   });
   await mz.bindCompiled({
      storage: stored as never,
      storageObserved: await mz.readStorageColumns(stored as never),
   });
   return { built, buildErrors, database, stored };
}

/**
 * What decides the planned source's build casts beyond its declared types:
 * the query time zone its rows are computed in, under which a build leaves a
 * `date` uncast (`storageBuildCasts`). An author source's own; for a
 * generated build source (a persisted view's), its source's and the view's
 * stages'.
 */
function castOptionsFor(
   pkg: Package,
   entry: { name: string; modelPath?: string },
): BuildCastOptions {
   const def = entry.modelPath
      ? pkg.getModel(entry.modelPath)?.getModelDef()
      : undefined;
   if (!def) return {};
   const struct = def.contents?.[entry.name];
   let queryTimezone: string | undefined;
   if (struct) {
      queryTimezone = queryTimezoneOf(struct);
   } else {
      const plan = planModelPersistedViews(def).plans.find(
         (p) => p.buildSourceName === entry.name,
      );
      const source = plan
         ? (SourceMap.of(def).node(plan.sourceID)?.def as
              | {
                   queryTimezone?: unknown;
                   fields?: {
                      type?: unknown;
                      name?: unknown;
                      as?: unknown;
                      pipeline?: unknown;
                   }[];
                }
              | undefined)
         : undefined;
      const view = source?.fields?.find(
         (f) => f.type === "turtle" && (f.as ?? f.name) === plan?.viewName,
      );
      queryTimezone = queryTimezoneOf({
         queryTimezone: source?.queryTimezone,
         query: {
            pipeline: Array.isArray(view?.pipeline) ? view.pipeline : [],
         },
      });
   }
   return queryTimezone ? { queryTimezone } : {};
}

/**
 * The scalar dimensions the planned source declares, read from its model's
 * compiled definition, or for a generated build source its plan entry's
 * columns: what a storage build casts its columns to. None when neither can
 * be read (the build then runs uncast, as a build does when it cannot read
 * the field list).
 */
/** The author's compiled source a plan entry names, or undefined (a generated build source). */
function structFor(
   pkg: Package,
   entry: { name: string; modelPath?: string },
): unknown {
   const def = entry.modelPath
      ? pkg.getModel(entry.modelPath)?.getModelDef()
      : undefined;
   return def?.contents?.[entry.name];
}

/** A plan entry's upstream tables, as the readings its plan read them from. */
function readingsOf(
   schemas: readonly UpstreamTableSchema[] | null | undefined,
): UpstreamSchemaReadings | undefined {
   if (!schemas) return undefined;
   return Object.fromEntries(
      schemas.map((t) => [
         upstreamTableKey(t),
         t.columns
            ? {
                 columns: t.columns,
                 ...(t.dialect ? { dialect: t.dialect } : {}),
              }
            : { unread: t.unread ?? "read_failed" },
      ]),
   );
}

function declaredColumnsFor(
   pkg: Package,
   entry: { name: string; modelPath?: string; columns?: unknown[] },
): DeclaredColumn[] {
   const def = entry.modelPath
      ? pkg.getModel(entry.modelPath)?.getModelDef()
      : undefined;
   const struct = def?.contents?.[entry.name] as
      | { fields?: { expressionType?: string }[] }
      | undefined;
   // A generated build source (a persisted view's) is no name of the author's
   // model: its plan entry's columns are the ones a build casts to
   // (`storageBuildCasts`, from the same field list).
   if (!struct) return declaredColumnsOf(entry.columns);
   return declaredColumnsOf(
      (struct?.fields ?? []).filter(
         (f) => f.expressionType === undefined || f.expressionType === "scalar",
      ),
   );
}

/** A leg's entry in a path report's `considered`, when it skipped. */
function skipOf(
   kind: "view" | "materialized",
   considered: readonly unknown[] | undefined,
): Pick<Answer, "viewSkip" | "servedSkip"> {
   const skip = (considered ?? []).find(
      (c) =>
         (c as { kind?: unknown }).kind === kind &&
         (c as { outcome?: unknown }).outcome === "skipped",
   ) as { reason?: unknown; detail?: unknown } | undefined;
   if (!skip) return {};
   return {
      [kind === "view" ? "viewSkip" : "servedSkip"]: {
         ...(typeof skip.reason === "string" ? { reason: skip.reason } : {}),
         ...(typeof skip.detail === "string" ? { detail: skip.detail } : {}),
      },
   };
}
