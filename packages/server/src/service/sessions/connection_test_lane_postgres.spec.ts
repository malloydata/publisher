// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A connection test runs in the `query` lane, so catalog reads holding the
 * `metadata` lane (at most two statements at a time per database) cannot make
 * it wait out `sessions.waitMs` and report a good connection as failed.
 */
// Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create and
// drop a database on.
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { Client } from "pg";
import { ConnectionPoolExhaustedError } from "../../errors";
import { installSettings } from "../../test_helpers/settings_env";
import {
   EnvironmentPooledPostgresConnection,
   testConnectionConfig,
} from "../connection";
import { withSessionScope } from "./scope";

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
// Long past the probe: the holds end when the test cancels them.
const HOLD_SECONDS = 60;

describe.skipIf(!PG_URL)("a Postgres connection test", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const warehouse = `conntestlane_${token}`;
   let admin: Client;
   let at: string;
   let restoreSettings: (() => void) | undefined;

   beforeAll(async () => {
      admin = new Client({ connectionString: PG_URL });
      await admin.connect();
      await admin.query(`CREATE DATABASE ${warehouse}`);
      const url = new URL(PG_URL!);
      url.pathname = `/${warehouse}`;
      at = url.toString();
      // The default cap of 5 (metadata's ceiling 2), and a short wait so a
      // statement the lane refuses fails within the catalog reads' hold.
      restoreSettings = installSettings({
         env: {
            PUBLISHER_SESSIONS_PER_DATABASE: "5",
            PUBLISHER_SESSIONS_WAIT_MS: "1000",
         },
      }).restore;
   });

   afterAll(async () => {
      restoreSettings?.();
      const failures: unknown[] = [];
      await admin
         ?.query(`DROP DATABASE IF EXISTS ${warehouse} WITH (FORCE)`)
         .catch((error: unknown) => failures.push(error));
      await admin?.end().catch((error: unknown) => failures.push(error));
      if (failures.length > 0) {
         throw new AggregateError(
            failures,
            "the test database was not dropped",
         );
      }
   });

   /** Resolves once `count` statements sleeping in the database are running. */
   async function sleeping(count: number): Promise<void> {
      for (let i = 0; i < 100; i++) {
         const { rows } = await admin.query(
            `SELECT count(*)::int AS n FROM pg_stat_activity
              WHERE datname = $1 AND state = 'active' AND query LIKE 'SELECT pg_sleep%'`,
            [warehouse],
         );
         if ((rows[0] as { n: number }).n >= count) return;
         await new Promise((resolve) => setTimeout(resolve, 50));
      }
      throw new Error(`${count} catalog reads never started`);
   }

   it("passes while two catalog reads hold the metadata lane", async () => {
      const holder = new EnvironmentPooledPostgresConnection({
         name: "holder",
         connectionString: at,
      });
      const catalogRead = (sql: string) =>
         withSessionScope({ lane: "metadata", path: "catalog" }, () =>
            holder.runSQL(sql),
         );
      let held: Promise<unknown>[] = [];
      try {
         held = [
            catalogRead(`SELECT pg_sleep(${HOLD_SECONDS})`),
            catalogRead(`SELECT pg_sleep(${HOLD_SECONDS})`),
         ];
         await sleeping(2);

         // The lane is full: a third catalog read waits out sessions.waitMs.
         const refused = await catalogRead("SELECT 1").catch(
            (error: unknown) => error,
         );
         expect(refused).toBeInstanceOf(ConnectionPoolExhaustedError);
         expect((refused as Error).message).toContain("for its metadata lane");

         // The connection test does not wait for it, and the lane is still
         // full while it runs: the holds last until they are cancelled below.
         const status = await testConnectionConfig({
            name: "probe",
            type: "postgres",
            postgresConnection: { connectionString: at },
         });
         expect(status).toEqual({ status: "ok", errorMessage: "" });
         await sleeping(2);
      } finally {
         await admin.query(
            `SELECT pg_cancel_backend(pid) FROM pg_stat_activity
              WHERE datname = $1 AND query LIKE 'SELECT pg_sleep%'`,
            [warehouse],
         );
         await Promise.allSettled(held);
         await holder.close();
      }
   });
});
