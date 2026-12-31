// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A database out of sessions never takes a package out of service, and never
 * sends its stored sources live. Each path is driven against a real Postgres
 * whose every free session is held by other clients (run the server with a
 * low `max_connections`, `superuser_reserved_connections=0` and
 * `reserved_connections=0`, so a superuser cannot slip past the limit):
 *
 * - a refresh (`?reload=true`) that cannot read an upstream keeps the stored
 *   tables built from it, never answering their sources live (a query fails
 *   with the database's own error while it is full), and reports the failed
 *   reload as stale. A column change made meanwhile leaves the stored tables
 *   serving within their bound once the database answers (docs/inputs.md,
 *   §5; since 0.25.0 a changed upstream no longer sends them live), until a
 *   reload reads the change, moves the address and answers live.
 * - a version rebound from the store while the database is full keeps
 *   serving, from the tables the store names (not live); a transient error
 *   that stops the rebind outright leaves the version serving its previous
 *   binding, retried in the background, and visible in `/status` once the
 *   attempts run out.
 * - a first load while the database is full refuses the files that read it,
 *   is reported as transient, and heals by itself;
 * - a wrong password is reported at once, not as transient;
 * - a wrong port reads as transient, so it is retried, but only up to the
 *   cap: then `/status` reports it with `transient`, `attempts` and
 *   `lastError`, so the misconfiguration surfaces.
 *
 * Opt-in, with PUBLISHER_TEST_POSTGRES_URL (a superuser URL).
 */

import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { Client } from "pg";
import { ServiceUnavailableError } from "../../src/errors";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { packageLoadProblems } from "../../src/service/server_root/environment_store";
import { parsePackageName, VersionRef } from "../../src/service/core/identity";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { Package } from "../../src/service/package/package";
import { setTransientRetryPolicyForTesting } from "../../src/service/package/transient_retry";
import type { ManifestEntry } from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import {
   recordedNativeSchema,
   withNativeSchema,
} from "../../src/test_helpers/host_manifest";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import { openTempStorage } from "../../src/test_helpers/temp_storage";
import {
   openPostgresWarehouse,
   POSTGRES_URL,
   type PostgresWarehouse,
} from "./r4/postgres_warehouse";
import type { HeldVersions } from "../../src/service/start/held_versions";
import { rebindTo } from "../../src/test_helpers/spec_environment";
import { heldModel } from "../../src/test_helpers/spec_environment";

/**
 * Every session the database has free, held until {@link Hogs.release}. A
 * client is opened until the database refuses one, so whatever else holds
 * sessions (this server's own pool, a DuckLake catalog) keeps what it has.
 */
class Hogs {
   private readonly clients: Client[] = [];
   refusal = "";

   constructor(private readonly url: string) {}

   /**
    * With `serverHoldsNone`, no other client holds a session anywhere on the
    * Postgres server first, so the refusal holds until {@link release}: a
    * backend closed before the hold (this server's at idle 0, or a one-shot
    * client's in another database, such as an earlier spec's) can still be
    * exiting, and `max_connections` counts the whole server, so its slot
    * would free after the database refused a hog.
    */
   async holdAll({ serverHoldsNone = false } = {}): Promise<void> {
      if (serverHoldsNone) {
         const probe = new Client({ connectionString: this.url });
         probe.on("error", () => undefined);
         await probe.connect();
         this.clients.push(probe);
         let others = "";
         await eventually(
            () =>
               `every other session on the server has exited (still open: ${others})`,
            async () => {
               const { rows } = await probe.query(
                  "SELECT pid, datname, application_name, state FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()",
               );
               others = JSON.stringify(rows);
               return rows.length === 0;
            },
         );
      }
      for (let i = 0; i < 200; i++) {
         const client = new Client({ connectionString: this.url });
         client.on("error", () => undefined);
         try {
            await client.connect();
         } catch (error) {
            this.refusal = (error as Error).message;
            return;
         }
         this.clients.push(client);
      }
      throw new Error("the database never ran out of sessions");
   }

   /** Run `sql` on a held session, so the database stays full. */
   async run(sql: string): Promise<void> {
      await this.clients[0].query(sql);
   }

   async release(): Promise<void> {
      for (const client of this.clients.splice(0)) {
         await client.end().catch(() => undefined);
      }
   }
}

/**
 * Poll `check` until it holds, or fail after `ms`. A check that throws counts
 * as not holding, and the last error it threw is in the failure's message.
 */
async function eventually(
   what: string | (() => string),
   check: () => boolean | Promise<boolean>,
   ms = 30_000,
): Promise<void> {
   const deadline = Date.now() + ms;
   let lastError: unknown;
   for (;;) {
      try {
         if (await check()) return;
      } catch (error) {
         lastError = error;
      }
      if (Date.now() > deadline) {
         const why =
            lastError === undefined
               ? ""
               : ` (last error: ${lastError instanceof Error ? lastError.message : String(lastError)})`;
         const said = typeof what === "string" ? what : what();
         throw new Error(`never: ${said}${why}`);
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
   }
}

/** What a statement that waited out its database's sessions is told. */
const NO_FREE_SESSION = "has no free database session";

const SEED = [
   `CREATE TABLE deals (deal_id text, amt int)`,
   `INSERT INTO deals VALUES ('d1', 10), ('d2', 20), ('d3', 30)`,
];

const MODEL = `##! experimental.persistence
#(materialize) name="public.t_deals"
source: deals is warehouse.table('public.deals') -> { select: * } extend {
  measure: n is count()
  measure: total is amt.sum()
}
source: deals_live is warehouse.table('public.deals') extend {
  measure: n is count()
  measure: total is amt.sum()
}
`;

const Q = (source: string) =>
   `run: ${source} -> { aggregate: n, total_text is total::string }`;

describe.skipIf(!POSTGRES_URL)(
   "a refresh while the database is out of sessions",
   () => {
      let pg: PostgresWarehouse;
      let hogs: Hogs;
      let reloadError = "";
      let during = "";
      let stale = "";
      let problems: ReturnType<typeof packageLoadProblems> = [];

      beforeAll(async () => {
         setTransientRetryPolicyForTesting({
            firstDelayMs: 300,
            maxDelayMs: 1_000,
         });
         // The session broker keeps a session it has used; at an idle time
         // of 0 it closes each one given back, so once the hogs take every
         // slot this server holds none either.
         pg = await openPostgresWarehouse(
            "tce_refresh",
            { "m.malloy": MODEL },
            SEED,
            { PUBLISHER_SESSIONS_IDLE_MS: "0" },
         );
         await pg.build();
         hogs = new Hogs(pg.warehouseUrl);
         expect(await pg.ask("m.malloy", Q("deals"))).toMatchObject({
            kind: "materialized",
         });

         await hogs.holdAll({ serverHoldsNone: true });
         try {
            await pg.reload();
         } catch (error) {
            reloadError = (error as Error).message;
         }
         during = await pg.ask("m.malloy", Q("deals")).then(
            (answer) => JSON.stringify(answer),
            (error: Error) => error.message,
         );
         stale = pg.env.getStaleCompileErrors().get("pkg")?.message ?? "";
         problems = packageLoadProblems("e1", pg.env);
      }, 300_000);

      afterAll(async () => {
         await hogs?.release();
         await pg?.close();
         setTransientRetryPolicyForTesting(undefined);
      });

      it("ran the database out of sessions, and the reload failed on it", () => {
         expect(hogs.refusal).toContain("too many clients");
         // The database refused this server's login; the read waited for a
         // session, as the broker makes it, and was told none came free.
         expect(reloadError).toContain(NO_FREE_SESSION);
      });

      it("never answers deals live while the database is full: the query fails waiting for a session", () => {
         expect(during).toContain(NO_FREE_SESSION);
      });

      it("reports the failed reload as stale, with its error alone, and never as transient for the unread upstream", () => {
         expect(stale).toContain(NO_FREE_SESSION);
         expect(stale).not.toContain("could not be read");
         // One /status entry for the package: stale, as a failed reload is;
         // the package serves, so it is not reported transient.
         expect(problems).toEqual([
            expect.objectContaining({ package: "pkg", stale: true }),
         ]);
         expect(problems[0]).not.toHaveProperty("transient");
         expect(problems[0]).not.toHaveProperty("sources");
      });

      it("keeps serving a table whose upstream changed once the database answers", async () => {
         // A column change made while the database was full.
         await hogs.run(
            "ALTER TABLE deals ALTER COLUMN amt TYPE numeric(12,2)",
         );
         await hogs.run("INSERT INTO deals VALUES ('d4', 40)");
         await hogs.release();
         // The session broker refuses until its cool-down after the
         // refused login ends.
         let live: Awaited<ReturnType<typeof pg.ask>> | undefined;
         await eventually("the database answers a query again", async () => {
            live = await pg.ask("m.malloy", Q("deals_live"));
            return true;
         });
         expect(live?.rows).toEqual([{ n: "4", total_text: "100.00" }]);
         // Within its bound the stored table answers, as built (docs/inputs.md,
         // §5): the upstream changed, but that no longer sends deals live.
         const after = await pg.ask("m.malloy", Q("deals"));
         expect(after.kind).toBe("materialized");
         expect(after.rows).toEqual([{ n: "3", total_text: "60" }]);
         expect(
            packageLoadProblems("e1", pg.env).filter((p) => p.transient),
         ).toEqual([]);

         // A reload once the database answers reads the retyped column: it
         // compiles, clears the stale report, and moves deals' address, so
         // deals answers live until a run builds its new table.
         await pg.reload();
         expect(pg.env.getStaleCompileErrors().get("pkg")).toBeUndefined();
         const reloaded = await pg.ask("m.malloy", Q("deals"));
         expect(reloaded.kind).toBe("live");
         expect(reloaded.rows).toEqual([{ n: "4", total_text: "100.00" }]);
      });
   },
);

/**
 * A fresh warehouse database on the test server, seeded with `seed`, and the
 * connection config an environment reaches it with.
 */
async function openWarehouse(prefix: string, seed: readonly string[]) {
   const parsed = new URL(POSTGRES_URL!);
   const database = `${prefix}_${process.pid}_${Date.now().toString(36)}`;
   const admin = new PostgresConnection({
      name: "admin",
      connectionString: POSTGRES_URL!,
   });
   await admin.runSQL(`CREATE DATABASE ${database}`);
   const url = `${parsed.protocol}//${parsed.username}:${parsed.password}@${parsed.host}/${database}`;
   const seeder = new PostgresConnection({
      name: "seed",
      connectionString: url,
   });
   for (const sql of seed) await seeder.runSQL(sql);
   await seeder.close();
   return {
      url,
      connection: {
         name: "warehouse",
         type: "postgres",
         postgresConnection: {
            host: parsed.hostname,
            port: Number(parsed.port || 5432),
            userName: decodeURIComponent(parsed.username),
            password: decodeURIComponent(parsed.password),
            databaseName: database,
         },
      },
      async drop() {
         await admin
            .runSQL(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`)
            .catch(() => undefined);
         await admin.close().catch(() => undefined);
      },
   };
}

/** A pg error as node-pg raises one for a database at max_connections. */
function tooManyClients(): Error {
   return Object.assign(new Error("sorry, too many clients already"), {
      code: "53300",
      severity: "FATAL",
   });
}

const VERSION_MODEL = `##! experimental.persistence
source: base is warehouse.table('public.t')

#(materialize) name="summary"
source: summary is base -> {
  group_by: a
  aggregate: n is count()
}
`;

describe.skipIf(!POSTGRES_URL)(
   "a version rebound from the store while the database is out of sessions",
   () => {
      const PKG = "pkg";
      let restore: () => void;
      let storage: Awaited<ReturnType<typeof openTempStorage>>;
      let warehouse: Awaited<ReturnType<typeof openWarehouse>>;
      let env: Environment;
      let hogs: Hogs;
      let stopBinds: (() => void) | undefined;
      let pkg: Package;
      let id: string;
      let store: Record<string, ManifestEntry> = {};
      /** Each store read throws this many times first, as a transient error. */
      let storeFailures = 0;
      const entries: Record<string, ManifestEntry> = {};

      const read = async () => {
         if (storeFailures > 0) {
            storeFailures--;
            throw tooManyClients();
         }
         return store;
      };

      /** `summary`'s total `n`: 2 live, else the bound table's `n`. */
      const total = async (): Promise<number> => {
         const res = await (await heldModel(pkg, "m.malloy"))!.runQuery(
            unrecordedAudit(),
            { query: "run: summary -> { aggregate: t is n.sum() }" },
            QueryPrivileges.of({ bypassFilters: true }),
         );
         return Number((res.compactResult as unknown as { t: number }[])[0].t);
      };

      const loaded = () =>
         env.getPackage(parsePackageName(PKG), false, {
            versionId: VersionRef.parse("1.0.0"),
         });

      const problems = () => packageLoadProblems("e1", env);
      /**
       * A run's rebind of its own version after its commit: nothing
       * rewrites its tables, so a transient failure keeps it serving.
       */
      const KEEP = { keepServingOnTransient: true };

      beforeAll(async () => {
         setTransientRetryPolicyForTesting({
            firstDelayMs: 200,
            maxDelayMs: 400,
            windowMs: 1_500,
         });
         restore = installSettings({
            env: { PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "0" },
         }).restore;
         await freshLoadPool();
         warehouse = await openWarehouse("tce_rebind", [
            "CREATE TABLE t (a bigint)",
            "INSERT INTO t VALUES (1), (2)",
            "CREATE TABLE summary_v1 AS SELECT 1::bigint AS a, 42::bigint AS n",
            "CREATE TABLE summary_v2 AS SELECT 1::bigint AS a, 7::bigint AS n",
         ]);
         hogs = new Hogs(warehouse.url);
         storage = await openTempStorage("tce-rebind-", {
            id: "env-1",
            name: "e1",
         });
         env = await Environment.create("e1", storage.envPath, [
            warehouse.connection as never,
         ]);
         env.bindVersions(storage.repo, "env-1", {
            downloaderFor: (_packageName, location) => async (stagingPath) => {
               await fs.promises.cp(location, stagingPath, { recursive: true });
            },
         });
         env.setRunStoreBindingResolver(read);
         // As a server does, but sooner.
         stopBinds = (
            env as unknown as { versionHolder: HeldVersions }
         ).versionHolder.bindEvery(200);
         const source = path.join(storage.root, "sources", "1.0.0");
         writePackageFiles(
            source,
            { "m.malloy": VERSION_MODEL },
            { manifest: { name: PKG, version: "1.0.0" } },
         );
         await env.getVersionService()!.publish(
            PKG,
            async (stagingPath) => {
               await fs.promises.cp(source, stagingPath, { recursive: true });
            },
            { sourceLocation: source, promotion: "on-publish" },
         );
         pkg = await loaded();
         id = Object.values(pkg.getBuildPlan()?.sources ?? {})[0]
            ?.sourceEntityId as string;
         const conn = await pkg
            .getMalloyConfig()
            .connections.lookupConnection("warehouse");
         for (const table of ["summary_v1", "summary_v2"]) {
            entries[table] = withNativeSchema(
               {
                  sourceEntityId: id,
                  sourceName: "summary",
                  physicalTableName: `public.${table}`,
                  connectionName: "warehouse",
               },
               await recordedNativeSchema(conn as never, `public.${table}`),
            ) as ManifestEntry;
         }
      }, 300_000);

      afterAll(async () => {
         stopBinds?.();
         await hogs?.release();
         await env?.closeAllConnections().catch(() => undefined);
         await (storage?.db as DuckDBConnection | undefined)?.close();
         if (storage) fs.rmSync(storage.root, { recursive: true, force: true });
         await warehouse?.drop();
         restore?.();
         setTransientRetryPolicyForTesting(undefined);
         await freshLoadPool();
      });

      it("serves the table the store names", async () => {
         expect(id).toBeString();
         store = { [id]: entries.summary_v1 };
         expect(await rebindTo(env, PKG, "1.0.0", read, KEEP)).toBe(false);
         expect(await total()).toBe(42);
      });

      it("keeps the version in service through a rebind while the database is full, then serves the table the store names", async () => {
         await hogs.holdAll();
         store = { [id]: entries.summary_v2 };
         await rebindTo(env, PKG, "1.0.0", read, KEEP);
         await hogs.release();
         // Still the version in service, not one loaded again after an
         // eviction. The bind could not read summary_v2's columns, so it
         // answered live meanwhile and reads them again in the background
         // (binding_lifecycle's unread retry): then it answers from the
         // table the store names.
         expect(await loaded()).toBe(pkg);
         await eventually(
            "summary answers from summary_v2",
            async () => (await total()) === 7,
         );
      });

      it("keeps the previous binding when a transient error stops the rebind, and retries it", async () => {
         storeFailures = 2;
         store = { [id]: entries.summary_v1 };
         expect(await rebindTo(env, PKG, "1.0.0", read, KEEP)).toBe(true);
         expect(await loaded()).toBe(pkg);
         expect(await total()).toBe(7);
         // Retried in the background: the third read answers.
         await eventually(
            "the retried rebind binds summary_v1",
            async () => (await total()) === 42,
         );
         expect(problems()).toEqual([]);
      });

      it("reports a rebind the retry window ran out on as transient, still serving", async () => {
         storeFailures = 100;
         store = { [id]: entries.summary_v2 };
         await rebindTo(env, PKG, "1.0.0", read, KEEP);
         await eventually(
            "the rebind's attempts run out",
            () => problems().length > 0,
         );
         expect(problems()).toEqual([
            expect.objectContaining({
               environment: "e1",
               package: PKG,
               stale: true,
               transient: true,
               attempts: expect.any(Number),
               lastError: "sorry, too many clients already",
            }),
         ]);
         expect(problems()[0].message).toContain(
            "Version 1.0.0 could not be rebound from the store",
         );
         expect(await loaded()).toBe(pkg);
         expect(await total()).toBe(42);
         // The database answers again: the next rebind clears it.
         storeFailures = 0;
         expect(await rebindTo(env, PKG, "1.0.0", read, KEEP)).toBe(false);
         expect(await total()).toBe(7);
         expect(problems()).toEqual([]);
      });

      it("keeps a version's pending retry when another version is published as latest", async () => {
         storeFailures = 1;
         store = { [id]: entries.summary_v1 };
         expect(await rebindTo(env, PKG, "1.0.0", read, KEEP)).toBe(true);
         expect(await total()).toBe(7);
         // A new latest loads while 1.0.0's retry waits.
         const source = path.join(storage.root, "sources", "3.0.0");
         writePackageFiles(
            source,
            { "m.malloy": VERSION_MODEL },
            { manifest: { name: PKG, version: "3.0.0" } },
         );
         await env.getVersionService()!.publish(
            PKG,
            async (stagingPath) => {
               await fs.promises.cp(source, stagingPath, { recursive: true });
            },
            { sourceLocation: source, promotion: "on-publish" },
         );
         await env.getPackage(parsePackageName(PKG), false);
         // 1.0.0's retry still runs, and binds summary_v1.
         await eventually(
            "1.0.0's retried rebind binds summary_v1",
            async () => (await total()) === 42,
         );
      });
   },
);

const PLAIN_MODEL = `source: deals is warehouse.table('public.deals') extend {
  measure: n is count()
}
`;

/**
 * A package configured, not yet loaded, over the warehouse `warehouse`
 * reaches with `connection` (the warehouse's own, unless overridden).
 */
async function openConfigured(
   prefix: string,
   override: Record<string, unknown> = {},
) {
   const warehouse = await openWarehouse(prefix, [
      "CREATE TABLE deals (deal_id text)",
      "INSERT INTO deals VALUES ('d1'), ('d2'), ('d3')",
   ]);
   const storage = await openTempStorage(`${prefix}-`, {
      id: "env-1",
      name: "e1",
   });
   writePackageFiles(
      path.join(storage.envPath, "pkg"),
      { "m.malloy": PLAIN_MODEL },
      { manifest: { name: "pkg", description: "fixture" } },
   );
   const env = await Environment.create("e1", storage.envPath, [
      {
         ...warehouse.connection,
         postgresConnection: {
            ...warehouse.connection.postgresConnection,
            ...override,
         },
      } as never,
   ]);
   env.registerConfiguredPackage("pkg");
   return {
      warehouse,
      env,
      problems: () => packageLoadProblems("e1", env),
      async close() {
         await env.closeAllConnections().catch(() => undefined);
         await (storage.db as DuckDBConnection).close();
         fs.rmSync(storage.root, { recursive: true, force: true });
         await warehouse.drop();
      },
   };
}

describe.skipIf(!POSTGRES_URL)("a first load", () => {
   let restore: () => void;

   beforeAll(async () => {
      setTransientRetryPolicyForTesting({
         firstDelayMs: 300,
         maxDelayMs: 600,
         windowMs: 1_500,
      });
      restore = installSettings({
         env: {
            PACKAGE_LOAD_SCHEMA_CACHE_BYTES: "0",
            PUBLISHER_SESSIONS_WAIT_MS: "1000",
         },
      }).restore;
      await freshLoadPool();
   });

   afterAll(async () => {
      restore?.();
      setTransientRetryPolicyForTesting(undefined);
      await freshLoadPool();
   });

   it("while the database is full is retried, reported as transient meanwhile, and answers once the database does", async () => {
      setTransientRetryPolicyForTesting({
         firstDelayMs: 1_000,
         maxDelayMs: 2_000,
         windowMs: 120_000,
      });
      const fixture = await openConfigured("tce_first");
      const deals = async () => {
         const loaded = await fixture.env.getPackage(
            parsePackageName("pkg"),
            false,
         );
         const result = await (await heldModel(loaded, "m.malloy"))!.runQuery(
            unrecordedAudit(),
            { query: "run: deals -> { aggregate: n }" },
            QueryPrivileges.of({ bypassFilters: true }),
         );
         return result.compactResult;
      };
      const hogs = new Hogs(fixture.warehouse.url);
      try {
         await hogs.holdAll();
         const first = await deals().catch((error: Error) => error);
         expect(first).toBeInstanceOf(ServiceUnavailableError);
         // What was not read, by name, is for the log and not for a caller.
         expect((first as Error).message).toBe(
            "Model m.malloy cannot answer: something that it reads could not be read. It is tried again when the package is queried or reloaded.",
         );
         // In loadErrors, which strict readiness reads, while it is tried again.
         expect(fixture.problems()).toEqual([
            expect.objectContaining({
               package: "pkg",
               transient: true,
               attempts: 1,
               lastError: expect.stringContaining(NO_FREE_SESSION),
            }),
         ]);
         await hogs.release();
         await eventually(
            "the background retry loads the package",
            async () =>
               JSON.stringify(await deals()) === JSON.stringify([{ n: 3 }]),
         );
         expect(fixture.problems()).toEqual([]);
      } finally {
         await hogs.release();
         await fixture.close();
         setTransientRetryPolicyForTesting({
            firstDelayMs: 300,
            maxDelayMs: 600,
            windowMs: 1_500,
         });
      }
   }, 120_000);

   it("with a wrong password fails at once, not as transient", async () => {
      const fixture = await openConfigured("tce_badpw", {
         password: "not-the-password",
      });
      try {
         const started = Date.now();
         // The boot's load: a listing no longer loads a configured package.
         await fixture.env.loadRegisteredPackages();
         expect(Date.now() - started).toBeLessThan(10_000);
         const problems = fixture.problems();
         expect(problems).toHaveLength(1);
         expect(problems[0].message).toContain(
            "password authentication failed",
         );
         expect(problems[0]).not.toHaveProperty("transient");
         expect(problems[0]).not.toHaveProperty("attempts");
         // None of its files answers, so it is not one that serves.
         expect(problems[0]).not.toHaveProperty("stale");
         // Nothing retries it.
         await new Promise((resolve) => setTimeout(resolve, 1_000));
         expect(fixture.problems()).toEqual(problems);
      } finally {
         await fixture.close();
      }
   }, 120_000);

   it("with a wrong port is retried until the retry window passes, then reported transient with its attempts and last error", async () => {
      // A port nothing listens on: ECONNREFUSED, which a database
      // restarting gives too.
      const fixture = await openConfigured("tce_badport", { port: 1 });
      try {
         // The boot's load: a listing no longer loads a configured package.
         await fixture.env.loadRegisteredPackages();
         expect(fixture.problems()).toHaveLength(1);
         await eventually("the retries run out", () =>
            fixture.problems()[0].message!.includes("is reloaded"),
         );
         const problems = fixture.problems();
         expect(problems).toEqual([
            expect.objectContaining({
               environment: "e1",
               package: "pkg",
               transient: true,
               attempts: expect.any(Number),
            }),
         ]);
         expect(problems[0].lastError).toContain("ECONNREFUSED");
         expect(problems[0].message).toContain("ECONNREFUSED");
         expect(problems[0]).not.toHaveProperty("stale");
      } finally {
         await fixture.close();
      }
   }, 120_000);
});
