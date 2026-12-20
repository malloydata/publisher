// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package load's Postgres schema read is cancelled on the database at the
 * load's deadline: the worker asks this thread for the schema, this thread
 * reads it through the session broker under the load's signal, and the broker
 * cancels the running statement when the signal aborts. Without that the
 * statement would run on, holding its session, long after the load failed.
 *
 * Needs a real Postgres: set PUBLISHER_TEST_POSTGRES_URL.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import * as fs from "fs";
import { Client } from "pg";
import { PackageLoadTimeoutError } from "../../../errors";
import { EnvironmentPooledPostgresConnection } from "../../connections/connection";
import { withPackageLoadDeadline } from "../../sessions/package_load_deadline";
import { installSettings } from "../../../test_helpers/settings_env";
import { writeTempPackage } from "../../../test_helpers/temp_package";
import { PackageLoadPool } from "./package_load_pool";

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;

/** This run's own slow function: unique, so no other run's or database's is replaced or dropped. */
const FN = `load_deadline_slow_${process.pid}_${Date.now()}`;

/** The marker the slow schema read's SQL carries, to find it in pg_stat_activity. */
const MARKER = FN;

describe.skipIf(!url)("a package load past its deadline, on Postgres", () => {
   let admin: Client;
   beforeAll(async () => {
      admin = new Client({ connectionString: url });
      await admin.connect();
      // Immutable, so the planner runs it while it plans the schema read's
      // `LIMIT 0` statement: a read that takes 30 s on the database, longer
      // than the metadata lane's own timeouts would let a lock wait last.
      await admin.query(`CREATE FUNCTION public.${FN}()
         RETURNS integer LANGUAGE plpgsql IMMUTABLE
         AS $$ BEGIN PERFORM pg_sleep(30); RETURN 1; END $$`);
   });
   afterAll(async () => {
      // Only the function this run created.
      await admin.query(`DROP FUNCTION IF EXISTS public.${FN}()`);
      await admin.end();
   });

   /** The statements of the slow read still running on the database. */
   async function running(): Promise<number> {
      const { rows } = await admin.query(
         `SELECT count(*)::int AS n FROM pg_stat_activity
           WHERE state = 'active' AND query LIKE '%${MARKER}%'
             AND pid <> pg_backend_pid()`,
      );
      return rows[0].n as number;
   }

   it("cancels the schema read on the database, not only the wait for it", async () => {
      const { dir } = writeTempPackage(
         {
            "slow.malloy": `source: slow is pg.sql("SELECT public.${FN}() AS a, '${MARKER}' AS m")\n`,
         },
         { prefix: "publisher-pg-deadline-" },
      );
      const duckdb = new DuckDBConnection("duckdb", ":memory:");
      const pg = new EnvironmentPooledPostgresConnection({
         name: "pg",
         connectionString: url!,
      });
      const malloyConfig = new MalloyConfig({ connections: {} });
      const connections = new FixedConnectionMap(
         new Map<
            string,
            DuckDBConnection | EnvironmentPooledPostgresConnection
         >([
            ["duckdb", duckdb],
            ["pg", pg],
         ]),
         "duckdb",
      );
      malloyConfig.wrapConnections(() => connections);
      const pool = new PackageLoadPool(1, undefined, { jobTimeoutMs: 600_000 });
      // The short deadline applies only to the timed load, after the
      // warm-up: a slow first Postgres login must not time out the warm-up.
      let settings: { restore: () => void } | undefined;
      try {
         // A worker started by an earlier load: the reads of the next load
         // must run under that load's own signal, not the context the worker
         // was made in. It reads Postgres too, so the login and the schema
         // read path are warm before the timed load: the deadline below
         // measures the cancel, not how long a first login takes.
         const { dir: warm } = writeTempPackage(
            {
               "fine.malloy": `source: fine is duckdb.sql("select 1 as a")\n`,
               "warm_pg.malloy": `source: warm_pg is pg.sql("SELECT 1 AS a")\n`,
            },
            { prefix: "publisher-pg-warm-" },
         );
         try {
            const warmed = await withPackageLoadDeadline("warm", () =>
               pool.loadPackage({
                  packagePath: warm,
                  packageName: "warm",
                  environmentName: "env",
                  malloyConfig,
                  defaultConnectionName: "duckdb",
               }),
            );
            // A model that did not compile comes back as a result, not a
            // rejection: the Postgres read the timed load relies on being
            // warm must have succeeded.
            expect(
               warmed.models
                  .map((m) => [m.modelPath, m.compilationError])
                  .sort((a, b) => String(a[0]).localeCompare(String(b[0]))),
            ).toEqual([
               ["fine.malloy", undefined],
               ["warm_pg.malloy", undefined],
            ]);
         } finally {
            fs.rmSync(warm, { recursive: true, force: true });
         }
         settings = installSettings({
            env: { PUBLISHER_PACKAGE_LOAD_TIMEOUT_MS: "3000" },
         });
         const started = Date.now();
         const loading = withPackageLoadDeadline("pkg", () =>
            pool.loadPackage({
               packagePath: dir,
               packageName: "pkg",
               environmentName: "env",
               malloyConfig,
               defaultConnectionName: "duckdb",
            }),
         );
         // The read is under way on the database before the deadline: watched
         // until it shows or the load settles, with no budget of its own.
         let settled = false;
         loading.then(
            () => (settled = true),
            () => (settled = true),
         );
         let seen = false;
         while (!seen && !settled) {
            seen = (await running()) > 0;
            if (!seen) await new Promise((r) => setTimeout(r, 100));
         }
         expect(seen).toBe(true);

         const failure = await loading.catch((error: unknown) => error);
         expect(failure).toBeInstanceOf(PackageLoadTimeoutError);
         expect((failure as PackageLoadTimeoutError).phase).toBe("compiling");
         expect(Date.now() - started).toBeLessThan(15_000);

         // Cancelled on the database at once, not left to run out its 30 s.
         let left = await running();
         const deadline = Date.now() + 2000;
         while (left > 0 && Date.now() < deadline) {
            await new Promise((r) => setTimeout(r, 100));
            left = await running();
         }
         expect(left).toBe(0);
      } finally {
         settings?.restore();
         await pool.shutdown();
         await pg.close().catch(() => undefined);
         await duckdb.close();
         fs.rmSync(dir, { recursive: true, force: true });
      }
   }, 60_000);
});
