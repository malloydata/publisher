// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Cancelling a materialization run, or deleting its package, stops the
 * Postgres statement the build is running and frees its session. The build
 * lane's session scope carries no signal (its cleanup must still get a
 * session), and Malloy's Postgres driver ignores `abortSignal`, so without the
 * statement's own scoped signal the backend ran on, holding its session until
 * it finished or `sessions.buildStatementTimeoutMs` ended it.
 *
 * On a build's CTAS and on an incremental delta's script: the backend leaves
 * `pg_stat_activity`, the broker's slot comes back, the staging table is
 * dropped and the previous table is untouched.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { Client } from "pg";
import * as path from "path";
import { __setPackageLoadPoolForTests } from "../../src/service/package/load/package_load_pool";
import { Environment } from "../../src/service/environment/environment";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { sessionBroker } from "../../src/service/sessions/instance";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const SUFFIX = Math.random().toString(36).slice(2, 8);
const SCHEMA = `cancel_stmt_${SUFFIX}`;
/** In the statement's text, to find its backend in pg_stat_activity. */
const MARKER = `cancel_marker_${SUFFIX}`;
const q = (name: string) => `${SCHEMA}.${name}`;

type Row = Record<string, unknown>;

/** Resolves once `read` answers true, or fails after `ms`. */
async function within(
   ms: number,
   what: string,
   read: () => Promise<boolean>,
): Promise<void> {
   const deadline = Date.now() + ms;
   while (!(await read())) {
      if (Date.now() > deadline) throw new Error(`${what} within ${ms} ms`);
      await new Promise((resolve) => setTimeout(resolve, 50));
   }
}

describe.skipIf(!POSTGRES_URL)(
   "cancelling a run stops its Postgres build statement",
   () => {
      let root: string;
      let envPath: string;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let env: Environment;
      let service: MaterializationService;
      let restore: () => void;
      let admin: Client;

      const sql = async (text: string): Promise<Row[]> => {
         const connection = await env.getMalloyConnection("warehouse");
         return (await connection.runSQL(text)).rows as Row[];
      };
      /** Malloy's Postgres connection answers each row as one `row` column. */
      const select = async (text: string): Promise<Row[]> =>
         (await sql(`SELECT row_to_json(t) AS "row" FROM (${text}) t`)).map(
            (r) => (r.row ?? r) as Row,
         );

      /** The backends running the marked statement now. */
      async function running(): Promise<number> {
         const { rows } = await admin.query(
            `SELECT count(*)::int AS n FROM pg_stat_activity
              WHERE state = 'active' AND wait_event = 'PgSleep' AND query LIKE '%${MARKER}%'
                AND query NOT LIKE '%pg_stat_activity%'
                AND pid <> pg_backend_pid()`,
         );
         return rows[0].n as number;
      }

      /** The broker's sessions in use on this connection's database. */
      function inUse(): number {
         return sessionBroker()
            .status()
            .filter((d) =>
               d.connections.some(
                  (c) => c.environment === ENV && c.connection === "warehouse",
               ),
            )
            .reduce((sum, d) => sum + d.inUse, 0);
      }

      async function tables(): Promise<string[]> {
         const rows = await select(
            `SELECT tablename FROM pg_tables WHERE schemaname = '${SCHEMA}' ORDER BY 1`,
         );
         return rows.map((r) => String(r.tablename));
      }

      const retire = (id: string) => {
         const running = (
            service as unknown as {
               runningAbortControllers: Map<string, unknown>;
            }
         ).runningAbortControllers;
         return within(30_000, "the run unwound", async () => !running.has(id));
      };

      /** `forceRefresh` rebuilds an unchanged full source, which is otherwise reused; a delta must not have it. */
      async function start(forceRefresh = false): Promise<Materialization> {
         return service.createMaterialization(ENV, PKG, { forceRefresh });
      }

      async function settle(id: string): Promise<Materialization> {
         await within(90_000, "the run settled", async () =>
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(
               (await repo.getMaterializationById(id))?.status ?? "",
            ),
         );
         await retire(id);
         return (await repo.getMaterializationById(id))!;
      }

      /** A run that finishes, so the table the next one replaces exists. */
      async function buildFast(): Promise<void> {
         const m = await settle((await start()).id);
         expect([m.status, m.error]).toEqual(["MANIFEST_FILE_READY", null]);
         // A finished build gives every statement's session back.
         expect(inUse()).toBe(0);
      }

      /** Open the gate, start a run, and wait for its marked statement. */
      async function startSlow(forceRefresh = false): Promise<Materialization> {
         await sql(`INSERT INTO ${q("gate")} VALUES (1)`);
         const m = await start(forceRefresh);
         await within(30_000, "the build statement started", async () => {
            return (await running()) === 1;
         });
         expect(inUse()).toBeGreaterThan(0);
         return m;
      }

      /** A stopped build's statement is gone from the database, and its session slot is back, well before the statement would have ended. */
      async function expectFreed(): Promise<void> {
         await within(10_000, "the backend left pg_stat_activity", async () => {
            return (await running()) === 0;
         });
         await within(10_000, "the session slot came back", async () => {
            return inUse() === 0;
         });
         // A slot that is free serves the next statement.
         expect(await select("SELECT 1 AS one")).toEqual([{ one: 1 }]);
      }

      beforeEach(async () => {
         restore = installSettings({ env: {} }).restore;
         await __setPackageLoadPoolForTests(null);
         admin = new Client({ connectionString: POSTGRES_URL });
         await admin.connect();
         ({ root, envPath, db, repo } = await openTempStorage(
            "cancel-statement-",
            { id: ENV_ID, name: ENV },
         ));
         env = await Environment.create(ENV, envPath, [
            {
               name: "warehouse",
               type: "postgres",
               postgresConnection: { connectionString: POSTGRES_URL },
            } as never,
         ]);
         await sql(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`);
         await sql(`CREATE SCHEMA ${SCHEMA}`);
         await sql(`CREATE TABLE ${q("gate")} (open int)`);
         // Sleeps only once the gate holds a row, and only in a statement
         // whose text names `kind`; the callers spell it split, so their own text never does.
         await sql(`CREATE FUNCTION ${q("nap")}(kind text) RETURNS text
            LANGUAGE plpgsql AS $$ BEGIN
              IF EXISTS (SELECT 1 FROM ${q("gate")})
                 AND position(kind in current_query()) > 0 THEN
                PERFORM pg_sleep(45);
              END IF;
              RETURN 'done';
            END $$`);
         await sql(`CREATE TABLE ${q("ev")} AS SELECT * FROM (VALUES
            (1, LOCALTIMESTAMP(0) - INTERVAL '3 hours', 10.0),
            (2, LOCALTIMESTAMP(0) - INTERVAL '2 hours', 20.0)
          ) AS t(id, loaded_at, amt)`);
         service = serviceOverEnvironment(
            () => repo,
            () => env,
         );
         // What the server wires, so a package delete stops its runs.
         env.setPackageRetiringHook((packageName) =>
            service.abortPackageRuns(ENV, packageName),
         );
      });

      afterEach(async () => {
         await sql(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`).catch(
            () => undefined,
         );
         await env.closeAllConnections().catch(() => undefined);
         await admin.end();
         await disposeTempStorage({ db, root });
         restore();
         await __setPackageLoadPoolForTests(null);
      });

      async function addPackage(model: string): Promise<void> {
         writePackageFiles(
            path.join(envPath, PKG),
            { "m.malloy": model },
            { manifest: { name: PKG, description: "fixture" } },
         );
         await env.addPackage(PKG);
      }

      const FULL = `##! experimental.persistence
source: base is warehouse.sql("SELECT ${q("nap")}('CREATE' || ' TABLE') AS s, '${MARKER}' AS marker, 1 AS k")

#(materialize) name="${q("slow")}"
source: slow is base -> { select: s, marker, k }
`;

      /** The incremental source, napping in statements whose text names `kind`. */
      const incremental = (kind: string) => `##! experimental.persistence
source: ev is warehouse.sql("SELECT id, loaded_at, amt, ${q("nap")}(${kind}) AS s, '${MARKER}' AS marker FROM ${q("ev")}")

#(materialize) name="${q("events")}" refresh="incremental" watermark="loaded_at" merge_key="id"
source: events is ev -> { select: id, loaded_at, amt, s, marker }
`;
      const INCREMENTAL = incremental("'MERGE' || ' INTO'");
      // The frontier probe, a `SELECT MAX(...)` over the source before the delta.
      const INCREMENTAL_PROBE = incremental("'MA' || 'X('");

      it("stops a build's CTAS when its run is stopped", async () => {
         await addPackage(FULL);
         await buildFast();
         const before = await select(`SELECT s, k FROM ${q("slow")}`);
         expect(before).toEqual([{ s: "done", k: 1 }]);

         const m = await startSlow(true);
         await service.stopMaterialization(ENV, PKG, m.id);
         await expectFreed();
         expect((await settle(m.id)).status).toBe("CANCELLED");

         // The staging table is dropped and the previous table is untouched.
         expect(await tables()).toEqual(["ev", "gate", "slow"]);
         expect(await select(`SELECT s, k FROM ${q("slow")}`)).toEqual(before);
      }, 180_000);

      it("stops a build's CTAS when its package is deleted", async () => {
         await addPackage(FULL);
         await buildFast();
         const m = await startSlow(true);
         await env.deletePackage(PKG);
         await expectFreed();
         expect((await settle(m.id)).status).toBe("CANCELLED");

         expect((await tables()).filter((t) => t !== "slow")).toEqual([
            "ev",
            "gate",
         ]);
      }, 180_000);

      it("stops an incremental delta's script when its run is stopped", async () => {
         await addPackage(INCREMENTAL);
         await buildFast();
         const before = await select(
            `SELECT id, amt FROM ${q("events")} ORDER BY id`,
         );
         expect(before.length).toBe(2);

         await sql(`INSERT INTO ${q("ev")} VALUES
            (3, LOCALTIMESTAMP(0) - INTERVAL '1 hour', 300.0)`);
         const m = await startSlow();
         await service.stopMaterialization(ENV, PKG, m.id);
         await expectFreed();
         expect((await settle(m.id)).status).toBe("CANCELLED");

         expect(await tables()).toEqual(["ev", "events", "gate"]);
         // The script's transaction went with its session: no partial delta.
         expect(
            await select(`SELECT id, amt FROM ${q("events")} ORDER BY id`),
         ).toEqual(before);
      }, 180_000);

      it("stops an incremental delta's script when its package is deleted", async () => {
         await addPackage(INCREMENTAL);
         await buildFast();
         await sql(`INSERT INTO ${q("ev")} VALUES
            (3, LOCALTIMESTAMP(0) - INTERVAL '1 hour', 300.0)`);
         const m = await startSlow();
         await env.deletePackage(PKG);
         await expectFreed();
         expect((await settle(m.id)).status).toBe("CANCELLED");
      }, 180_000);

      it("stops an incremental run's read of the source frontier, and the next run still deltas", async () => {
         await addPackage(INCREMENTAL_PROBE);
         await buildFast();
         const before = await select(
            `SELECT id, amt FROM ${q("events")} ORDER BY id`,
         );
         await sql(`INSERT INTO ${q("ev")} VALUES
            (3, LOCALTIMESTAMP(0) - INTERVAL '1 hour', 300.0)`);
         const m = await startSlow();
         await service.stopMaterialization(ENV, PKG, m.id);
         await expectFreed();
         expect((await settle(m.id)).status).toBe("CANCELLED");
         expect(await tables()).toEqual(["ev", "events", "gate"]);
         expect(
            await select(`SELECT id, amt FROM ${q("events")} ORDER BY id`),
         ).toEqual(before);

         // The cancelled read was not taken for "skip" or "seed": the boundary
         // is kept, and the next run applies the delta.
         await sql(`DELETE FROM ${q("gate")}`);
         const next = await settle((await start()).id);
         expect([next.status, next.error]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         const entry = Object.values(
            (next.manifest as { entries: Record<string, { refresh?: string }> })
               .entries,
         )[0];
         expect(entry.refresh).toBe("delta");
         expect(
            (await select(`SELECT count(*)::int AS n FROM ${q("events")}`))[0]
               .n,
         ).toBe(3);
      }, 180_000);
   },
);
