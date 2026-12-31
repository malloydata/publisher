// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The extract variant's environment: packages served through the real path
 * (an Environment, the package's own load, a standalone MaterializationService
 * run that builds each extract's generation, and its bind), over a managed
 * DuckLake catalog in Postgres, as production configures one: the managed
 * connection `credible`, and a storage destination of the same name over its
 * catalog building into `extracts`. Queries are answered as
 * {@link package_runner.ts} answers them ({@link answerOf}).
 *
 * The origin is the package sandbox (`duckdb`); the Postgres connection
 * `pg` over a database of its own, created with C collation so a text
 * column compares as the copy does unless a fixture declares otherwise; or
 * a warehouse connection the caller configures, `wh` (a real-warehouse
 * run). Every database and directory it makes is dropped by `close`.
 *
 * Opt-in: the catalog needs PUBLISHER_TEST_POSTGRES_URL.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { PostgresConnection } from "@malloydata/db-postgres";
import type { GivenValue } from "@malloydata/malloy";
import * as fs from "fs";
import * as path from "path";
import { type HttpErrorAnswer, internalErrorToHttpError } from "../../errors";
import { unrecordedAudit } from "../../service/governance/access_record";
import { Environment } from "../../service/environment/environment";
import { parsePackageName } from "../../service/core/identity";
import type { components } from "../../api";
import type { Package } from "../../service/package/package";
import type { MaterializationService } from "../../service/materialization/run/materialization_service";
import type { PlannedExtract } from "../../service/materialization/domain/extract_generation";
import { QueryPrivileges } from "../../service/query/model_query_request";
import type {
   Materialization,
   ResourceRepository,
} from "../../storage/DatabaseInterface";
import type { DuckDBConnection } from "../../storage/duckdb/DuckDBConnection";
import {
   runToSettled,
   serviceOverEnvironment,
} from "../materialization_service_harness";
import { writePackageFiles } from "../temp_package";
import { openTempStorage } from "../temp_storage";
import { answerOf, freshLoadPool, type Outcome } from "./package_runner";
import { heldModel } from "../spec_environment";

/** The managed connection, and the storage destination over its catalog. */
const MANAGED = "credible";
/** The Postgres origin's connection name. */
const POSTGRES_ORIGIN = "pg";
/** A caller-configured warehouse origin's connection name. */
export const WAREHOUSE_ORIGIN = "wh";

export interface ExtractEnvironment {
   readonly environment: Environment;
   /** Its store, where the environment is `env-1`. */
   readonly repository: ResourceRepository;
   /** Runs its packages' builds. */
   readonly service: MaterializationService;
   /**
    * Write `files` as package `name` and load it; the load's error message
    * when it fails, else undefined.
    */
   addPackage(
      name: string,
      files: Record<string, string>,
   ): Promise<string | undefined>;
   /** Rewrite one file of a package in place, as an origin's data changes. */
   writeFile(name: string, file: string, text: string): void;
   /** Reload package `name` from its files, as `?reload=true` does. */
   reload(name: string): Promise<void>;
   /** Package `name`'s stored entries, as its load derived them. */
   buildPlan(name: string): Promise<ReturnType<Package["getBuildPlan"]>>;
   /** Package `name`'s one build plan, extracts included (`GET …/build-plan`). */
   onePlan(name: string): Promise<components["schemas"]["BuildPlan"]>;
   /** Run `query` in `model` of package `name`, as the package serves it now. */
   run(
      name: string,
      model: string,
      query: string,
      givens?: Record<string, GivenValue>,
      /** More of the request: a REST call's `sourceName`/`queryName`, `filterParams`. */
      request?: Record<string, unknown>,
   ): Promise<Outcome>;
   /**
    * The HTTP answer a failed {@link run} of `query` maps to, or undefined
    * when it answers.
    */
   httpError(
      name: string,
      model: string,
      query: string,
   ): Promise<HttpErrorAnswer | undefined>;
   /** Package `name`'s extract plan, as its load planned it. */
   extractPlan(name: string): Promise<readonly PlannedExtract[]>;
   /** The finding code of each extract of package `name` that `/status` reports refused. */
   refusedCodes(name: string): Promise<string[]>;
   /** A standalone run of package `name`, settled: what it built and failed. */
   build(
      name: string,
      /** The run's options, as `POST …/materializations` takes them. */
      options?: Parameters<MaterializationService["createMaterialization"]>[2],
   ): Promise<Materialization>;
   /**
    * Package `name`'s refused sources, as its build plan holds them
    * (`[name, reason, origin, message]`), and its warnings that name a
    * refusal's code (`[subject, code, reason, message]`).
    */
   refusals(name: string): Promise<{
      refused: [string, string, string | undefined, string | undefined][];
      warnings: [
         string | undefined,
         string | undefined,
         string | undefined,
         string,
      ][];
   }>;
   /** Statements on the origin connection, `pg` or `wh` (none without one). */
   origin(...statements: string[]): Promise<void>;
   /** The catalog, as a writer sees it: the last statement's rows. */
   lake(sql: string): Promise<Record<string, unknown>[]>;
   /** The managed database's data path on disk, where its files are written. */
   dataPath: string;
   close(): Promise<void>;
}

export async function openExtractEnvironment(options: {
   postgresUrl: string;
   /** Also configure a Postgres origin, `pg`. */
   postgresOrigin?: boolean;
   /** Also configure this warehouse connection as the origin, `wh`. */
   warehouseOrigin?: Record<string, unknown>;
   /** The storage destination's name, where it is not the managed connection's. */
   destination?: string;
}): Promise<ExtractEnvironment> {
   await freshLoadPool();
   const token = `${process.pid}_${Date.now().toString(36)}`;
   const catalogDb = `xconf_cat_${token}`;
   const originDb = `xconf_org_${token}`;
   const { root, envPath, db, repo } = await openTempStorage("xconf-", {
      id: "env-1",
      name: "e1",
   });
   const parsed = new URL(options.postgresUrl);
   const pg = {
      host: parsed.hostname,
      port: Number(parsed.port || 5432),
      userName: decodeURIComponent(parsed.username),
      password: decodeURIComponent(parsed.password),
   };
   const admin = new PostgresConnection({
      name: "admin",
      connectionString: options.postgresUrl,
   });
   const dataPath = path.join(root, "lake") + "/";
   fs.mkdirSync(dataPath);
   const attach = `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS ${MANAGED} (DATA_PATH '${dataPath}')`;
   const lake = async (sql: string) => {
      const instance = await DuckDBInstance.create(":memory:");
      const w = await instance.connect();
      try {
         await w.run(
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
         );
         await w.run(attach);
         return (await (await w.run(sql)).getRowObjectsJson()) as Record<
            string,
            unknown
         >[];
      } finally {
         w.closeSync();
         instance.closeSync();
      }
   };
   let env: Environment | undefined;
   const close = async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await (db as DuckDBConnection).close().catch(() => undefined);
      for (const name of [catalogDb, originDb]) {
         await admin
            .runSQL(`DROP DATABASE IF EXISTS ${name} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin.close().catch(() => undefined);
      fs.rmSync(root, { recursive: true, force: true });
   };
   let service: MaterializationService;
   try {
      await admin.runSQL(`CREATE DATABASE ${catalogDb}`);
      await lake(`CREATE SCHEMA ${MANAGED}.extracts`);
      if (options.postgresOrigin) {
         await admin.runSQL(
            `CREATE DATABASE ${originDb} ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0`,
         );
      }
      const catalog = {
         postgresConnection: { ...pg, databaseName: catalogDb },
      };
      const storage = { bucketUrl: dataPath };
      env = await Environment.create(
         "e1",
         envPath,
         [
            {
               name: MANAGED,
               type: "ducklake",
               managed: true,
               ducklakeConnection: { catalog, storage },
            },
            ...(options.postgresOrigin
               ? [
                    {
                       name: POSTGRES_ORIGIN,
                       type: "postgres",
                       postgresConnection: { ...pg, databaseName: originDb },
                    },
                 ]
               : []),
            ...(options.warehouseOrigin
               ? [{ ...options.warehouseOrigin, name: WAREHOUSE_ORIGIN }]
               : []),
         ] as never,
         [
            {
               name: options.destination ?? MANAGED,
               type: "ducklake",
               ducklakeConnection: {
                  catalog,
                  storage,
                  destinationSchema: "extracts",
               },
            },
         ] as never,
      );
      service = serviceOverEnvironment(
         () => repo as ResourceRepository,
         () => env!,
      );
   } catch (error) {
      await close();
      throw error;
   }
   const packageOf = (name: string) =>
      env!.getPackage(parsePackageName(name), false);
   const runOn = (
      loaded: NonNullable<ReturnType<Package["getModel"]>>,
      query: string,
      givens?: Record<string, GivenValue>,
      request?: Record<string, unknown>,
   ) =>
      loaded.runQuery(
         unrecordedAudit(),
         {
            ...(query ? { query } : {}),
            ...(givens ? { givens } : {}),
            ...request,
         } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );

   return {
      environment: env,
      repository: repo,
      service,
      async addPackage(name, files) {
         writePackageFiles(path.join(envPath, name), files, {
            manifest: { name, description: "extract conformance fixture" },
         });
         try {
            await env!.addPackage(name);
            await packageOf(name);
            return undefined;
         } catch (error) {
            return error instanceof Error ? error.message : String(error);
         }
      },
      writeFile(name, file, text) {
         fs.writeFileSync(path.join(envPath, name, file), text);
      },
      async run(name, model, query, givens, request) {
         try {
            const loaded = await heldModel(await packageOf(name), model);
            if (!loaded) return { error: `${model} did not load` };
            return {
               answer: answerOf(await runOn(loaded, query, givens, request)),
            };
         } catch (error) {
            return {
               error: error instanceof Error ? error.message : String(error),
            };
         }
      },
      async httpError(name, model, query) {
         const loaded = await heldModel(await packageOf(name), model);
         if (!loaded) throw new Error(`${model} did not load`);
         try {
            await runOn(loaded, query);
            return undefined;
         } catch (error) {
            return internalErrorToHttpError(error as Error, { log: false });
         }
      },
      extractPlan: async (name) => (await packageOf(name)).getExtractPlan(),
      async refusedCodes(name) {
         const pkg = await packageOf(name);
         await pkg.refreshExtractStatuses();
         return (pkg.extractStatusesNow() ?? [])
            .filter((s) => s.state === "refused")
            .map((s) => s.finding?.code ?? "(no finding)");
      },
      build: (name, options) =>
         runToSettled(service, repo, "e1", name, undefined, options),
      reload: async (name) => {
         await env!.getPackage(parsePackageName(name), true);
      },
      onePlan: async (name) => (await packageOf(name)).getBuildPlan(),
      buildPlan: async (name) =>
         (await packageOf(name)).getBuildPlan({ mechanism: "stored" }),
      async refusals(name) {
         const pkg = await packageOf(name);
         const refused = Object.values(
            pkg.getBuildPlan({ mechanism: "stored" })?.refusedSources ?? {},
         ).map(
            (r) =>
               [r.name, r.reason, r.origin, r.message] as [
                  string,
                  string,
                  string | undefined,
                  string | undefined,
               ],
         );
         const warnings = pkg
            .annotationFindingWarnings()
            .map(
               (w) =>
                  [w.subject, w.code, w.reason, w.message] as [
                     string | undefined,
                     string | undefined,
                     string | undefined,
                     string,
                  ],
            );
         return { refused, warnings };
      },
      async origin(...statements) {
         if (statements.length === 0) return;
         const name = options.warehouseOrigin
            ? WAREHOUSE_ORIGIN
            : options.postgresOrigin
              ? POSTGRES_ORIGIN
              : undefined;
         if (!name) throw new Error("this environment has no origin to seed");
         const connection = await env!.getMalloyConnection(name);
         for (const sql of statements) await connection.runSQL(sql);
      },
      lake,
      dataPath,
      close,
   };
}
