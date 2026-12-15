// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />
import { PostgresConnection } from "@malloydata/db-postgres";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import { Client } from "pg";
import {
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";
import { withRolledBackTransaction } from "../../../src/test_helpers/rolled_back_transaction";
import { fixtureDDL, writePackage } from "./fixture";
import {
   describeSessions,
   dockerLogReader,
   LOG_LINE_PREFIX,
   longestHandoffOverlap,
   maxOpenAtOnce,
   parseSessionLog,
   type Session,
} from "./session_log";

/**
 * How many Postgres sessions Publisher opens against one customer database,
 * read from the database server's own connection log rather than from
 * anything Publisher reports. Its Postgres connections log in as a role only
 * this spec uses, so every session in the log under that role is
 * Publisher's.
 *
 * Each step runs on a fresh server, so no schema cache is warm, and stops it
 * before the next, so every session it opened has closed. Per step the spec
 * reads three numbers: logins (sessions opened), the most open at once, and
 * logins the database refused. A refusal counts even when a retry recovered
 * from it.
 *
 * Every step holds the session broker's invariants against the database's
 * cap (docs/database-sessions.md §12): never more sessions open at once than
 * the cap; logins at most the cap plus a small reconnect allowance, since the
 * broker reuses its sessions; and no login refused.
 *
 * Opt-in. It needs:
 * - PUBLISHER_TEST_POSTGRES_URL: a superuser URL on a server the spec may
 *   create roles and databases on and reconfigure logging for;
 * - PUBLISHER_TEST_POSTGRES_CONTAINER: that server's Docker container, whose
 *   log the spec reads with `docker logs`.
 * Where PUBLISHER_TEST_SESSION_BUDGET is set (the CI job that runs it), a
 * missing variable fails instead of skipping, so a broken job cannot pass.
 */

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const container = process.env.PUBLISHER_TEST_POSTGRES_CONTAINER;
const required = !!process.env.PUBLISHER_TEST_SESSION_BUDGET;
const enabled = !!url && !!container;
setDefaultTimeout(600_000);

/** The broker's invariants, against the database's cap. */
const BUDGET = {
   /** The role's CONNECTION LIMIT: a backstop against a runaway, not the check. */
   roleConnectionLimit: 3,
   /** The database's cap in most steps (`sessions.perDatabase`). */
   cap: 1,
   /** The cap of the steps that need lanes with floors: the role's limit. */
   laneCap: 3,
   /**
    * Logins a step may take past its cap: a session the database or the
    * broker closed (idle for `sessions.idleMs`, or broken) is opened again.
    */
   reconnectAllowance: 3,
   /**
    * Ten reloads at once of a package served from a `location`: it is a
    * published version, so `?reload=true` answers before it reads the
    * database.
    */
   sessionsTenReloadsOfAVersion: 0,
   /** Logins refused, summed over every step but the busy one. */
   refusals: 0,
};

/** How long the role must open no session before a step counts as done. */
const QUIET_MS = 5_000;

/**
 * The longest a handoff may overlap before the spec cannot tell it from a
 * second session. Two sessions that overlap by less than the measured gap
 * read as one, so a large gap would hide real overlaps; CI measures 0 ms, and
 * a runner slower than this fails calibration rather than passing blind.
 */
const MAX_EXIT_GAP_MS = 50;

interface StepResult {
   sessions: Session[];
   refusals: number;
   atOnce: number;
}

describe.skipIf(!enabled && !required)(
   "Postgres sessions Publisher opens against one database",
   () => {
      const token = Math.random().toString(36).slice(2, 8);
      const role = `publisher_budget_${token}`;
      const database = `budget_${token}`;
      const password = `pw_${token}`;
      const readLog = container ? dockerLogReader(container) : () => "";
      const dirs: { cleanup(): void }[] = [];
      const packageDirs: Record<string, string> = {};
      let admin: PostgresConnection;
      let pg: { host: string; port: number };
      let exitGapMs = 0;
      let refusalsOutsideBusy = 0;
      const servers: SpawnedServer[] = [];

      const json = { "content-type": "application/json" };
      const envUrl = (s: SpawnedServer) =>
         `${s.baseUrl}/api/v0/environments/e1`;

      const connection = () => ({
         name: "pg",
         type: "postgres",
         postgresConnection: {
            host: pg.host,
            port: pg.port,
            userName: role,
            password,
            databaseName: database,
         },
      });

      async function spawn(
         packages: string[],
         {
            cap = BUDGET.cap,
            environments = ["e1"],
            env = {},
         }: {
            cap?: number;
            environments?: string[];
            env?: Record<string, string>;
         } = {},
      ): Promise<SpawnedServer> {
         const server = await spawnServer({
            config: {
               frozenConfig: false,
               environments: environments.map((name) => ({
                  name,
                  packages: packages.map((p) => ({
                     name: p,
                     location: packageDirs[p],
                  })),
                  connections: [connection()],
               })),
            },
            env: { PUBLISHER_SESSIONS_PER_DATABASE: String(cap), ...env },
         });
         servers.push(server);
         await server.waitUntilServing(120_000);
         return server;
      }

      /** Publishes a fixture package on a running server: a cold load. */
      function addPackage(
         server: SpawnedServer,
         name: string,
         signal?: AbortSignal,
      ): Promise<Response> {
         return fetch(`${envUrl(server)}/packages`, {
            method: "POST",
            headers: json,
            body: JSON.stringify({ name, location: packageDirs[name] }),
            signal,
         });
      }

      /** Polls the log until the role has opened no session for QUIET_MS. */
      async function waitQuiet(): Promise<void> {
         const deadline = Date.now() + 120_000;
         let count = -1;
         let since = Date.now();
         for (;;) {
            const now = parseSessionLog(readLog(), role).sessions.length;
            if (now !== count) {
               count = now;
               since = Date.now();
            } else if (Date.now() - since >= QUIET_MS) {
               return;
            }
            if (Date.now() > deadline) {
               throw new Error("the role kept opening sessions for 120 s");
            }
            await new Promise((r) => setTimeout(r, 250));
         }
      }

      /** Polls the log until every session of the role has closed. */
      async function waitAllClosed(): Promise<void> {
         const deadline = Date.now() + 15_000;
         for (;;) {
            const { sessions } = parseSessionLog(readLog(), role);
            if (sessions.every((s) => s.end !== undefined)) return;
            if (Date.now() > deadline) {
               throw new Error(
                  `sessions still open after the server stopped:\n${describeSessions(
                     sessions.filter((s) => s.end === undefined),
                  )}`,
               );
            }
            await new Promise((r) => setTimeout(r, 200));
         }
      }

      /** Runs `act`, then reads what the role did in the log while it ran. */
      async function measure(
         name: string,
         act: () => Promise<void>,
         { busy = false } = {},
      ): Promise<StepResult> {
         await waitAllClosed();
         const before = parseSessionLog(readLog(), role);
         await act();
         // Work a load starts in the background (the collation probes) runs
         // after its request answers, so the server stops only once the role
         // has opened no session for QUIET_MS.
         await waitQuiet();
         for (const s of servers.splice(0)) await s.stop();
         await waitAllClosed();
         const after = parseSessionLog(readLog(), role);
         const sessions = after.sessions.slice(before.sessions.length);
         const refusals = after.refusals.length - before.refusals.length;
         const atOnce = maxOpenAtOnce(sessions, exitGapMs);
         if (!busy) refusalsOutsideBusy += refusals;
         console.log(
            `[session budget] ${name}: opened=${sessions.length} atOnce=${atOnce} refused=${refusals}`,
         );
         if (process.env.PUBLISHER_TEST_SESSION_BUDGET_VERBOSE) {
            console.log(describeSessions(sessions));
         }
         return { sessions, refusals, atOnce };
      }

      /** The broker's invariants for a step run at `cap`. */
      function expectWithinCap(step: StepResult, cap = BUDGET.cap): void {
         // Recomputed, so the calibration step uses the gap it just measured.
         step.atOnce = maxOpenAtOnce(step.sessions, exitGapMs);
         if (step.atOnce > cap) {
            throw new Error(
               `${step.atOnce} sessions open at once (cap ${cap}):\n${describeSessions(step.sessions)}`,
            );
         }
         if (step.sessions.length > cap + BUDGET.reconnectAllowance) {
            throw new Error(
               `${step.sessions.length} logins (cap ${cap} + ${BUDGET.reconnectAllowance} reconnects):\n${describeSessions(step.sessions)}`,
            );
         }
         expect(step.refusals).toBe(0);
      }

      beforeAll(async () => {
         if (!enabled) {
            throw new Error(
               "PUBLISHER_TEST_SESSION_BUDGET is set, so this spec must run: set PUBLISHER_TEST_POSTGRES_URL and PUBLISHER_TEST_POSTGRES_CONTAINER.",
            );
         }
         admin = new PostgresConnection({
            name: "admin",
            connectionString: url!,
         });
         // Postgres logs every session's start and end and every refused
         // login; the prefix gives each line a time, process and user.
         await admin.runSQL(`ALTER SYSTEM SET log_connections = on`);
         await admin.runSQL(`ALTER SYSTEM SET log_disconnections = on`);
         await admin.runSQL(
            `ALTER SYSTEM SET log_line_prefix = '${LOG_LINE_PREFIX}'`,
         );
         await admin.runSQL(`SELECT pg_reload_conf()`);
         // CONNECTION LIMIT does not apply to superusers.
         await admin.runSQL(
            `CREATE ROLE ${role} LOGIN NOSUPERUSER PASSWORD '${password}' CONNECTION LIMIT ${BUDGET.roleConnectionLimit}`,
         );
         // Each session's statements, so a failure names the code path.
         await admin.runSQL(`ALTER ROLE ${role} SET log_statement = 'all'`);
         await admin.runSQL(`CREATE DATABASE ${database} OWNER ${role}`);
         const parsed = new URL(url!);
         pg = { host: parsed.hostname, port: Number(parsed.port || 5432) };
         parsed.pathname = `/${database}`;
         const fixtureAdmin = new PostgresConnection({
            name: "fixture",
            connectionString: parsed.toString(),
         });
         for (const sql of fixtureDDL(role)) await fixtureAdmin.runSQL(sql);
         await fixtureAdmin.close();
         for (const name of ["empty", "p1", "p2", "p3"]) {
            const dir = tempDir(`session-budget-${name}-`);
            dirs.push(dir);
            writePackage(dir.dir, name, name === "empty");
            packageDirs[name] = dir.dir;
         }
      });

      afterAll(async () => {
         for (const s of servers) await s.stop().catch(() => undefined);
         for (const d of dirs) d.cleanup();
         if (admin) {
            // The server is shared (later CI steps use it), so its logging
            // goes back to its configured values.
            for (const setting of [
               "log_connections",
               "log_disconnections",
               "log_line_prefix",
            ]) {
               await admin
                  .runSQL(`ALTER SYSTEM RESET ${setting}`)
                  .catch(() => undefined);
            }
            await admin
               .runSQL(`SELECT pg_reload_conf()`)
               .catch(() => undefined);
            // FORCE ends the sessions still on the database and waits for
            // them, which pg_terminate_backend does not; DROP ROLE needs them
            // gone.
            await admin
               .runSQL(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`)
               .catch(() => undefined);
            await admin
               .runSQL(`DROP ROLE IF EXISTS ${role}`)
               .catch(() => undefined);
            await admin.close();
         }
      });

      it("calibrates: sessions one after another read as one at a time", async () => {
         // Each query's session closed as it comes back (idle 0), and logins
         // unthrottled, so these sessions are known to run one after another:
         // how much they overlap in the log is its exit gap.
         const QUERIES = 50;
         let loaded = 0;
         const step = await measure("calibrate", async () => {
            const server = await spawn(["p1"], {
               env: {
                  PUBLISHER_SESSIONS_IDLE_MS: "0",
                  PUBLISHER_SESSIONS_LOGINS_PER_SECOND: "1000",
                  PUBLISHER_SESSIONS_LOGIN_BURST: "1000",
               },
            });
            const load = await fetch(`${envUrl(server)}/packages/p1`);
            expect(load.status).toBe(200);
            await waitQuiet();
            loaded = parseSessionLog(readLog(), role).sessions.length;
            for (let i = 0; i < QUERIES; i++) {
               const res = await fetch(
                  `${envUrl(server)}/packages/p1/models/m1.malloy/query`,
                  {
                     method: "POST",
                     headers: json,
                     body: JSON.stringify({
                        query: "run: m1_base -> { aggregate: row_count }",
                     }),
                  },
               );
               expect(res.status).toBe(200);
               await res.arrayBuffer();
            }
         });
         // Only the queries' sessions, which are known to run one at a time.
         const queries = step.sessions.slice(
            step.sessions.length -
               (parseSessionLog(readLog(), role).sessions.length - loaded),
         );
         // The log is read: every query's session is in it.
         expect(queries.length).toBe(QUERIES);
         exitGapMs = longestHandoffOverlap(queries);
         console.log(
            `[session budget] exit gap ${exitGapMs} ms over ${queries.length} sessions`,
         );
         expect(exitGapMs).toBeLessThan(MAX_EXIT_GAP_MS);
         expect(step.refusals).toBe(0);
         expect(maxOpenAtOnce(step.sessions, exitGapMs)).toBeLessThanOrEqual(
            BUDGET.cap,
         );
      });

      it("500 queries one after another reuse the cap's sessions", async () => {
         const step = await measure("500 queries", async () => {
            const server = await spawn(["p1"]);
            for (let i = 0; i < 500; i++) {
               const res = await fetch(
                  `${envUrl(server)}/packages/p1/models/m1.malloy/query`,
                  {
                     method: "POST",
                     headers: json,
                     body: JSON.stringify({
                        query: "run: m1_base -> { aggregate: row_count }",
                     }),
                  },
               );
               expect(res.status).toBe(200);
               await res.arrayBuffer();
            }
         });
         expect(step.sessions.length).toBeGreaterThan(0);
         expectWithinCap(step);
      });

      it("one cold load", async () => {
         const step = await measure("one cold load", async () => {
            const server = await spawn(["empty"]);
            const res = await addPackage(server, "p1");
            expect(res.status).toBe(200);
         });
         expectWithinCap(step);
      });

      it("three packages loading at once", async () => {
         const step = await measure("three loads", async () => {
            // Configured packages publish one after another before the
            // server serves, so the three are added at once afterwards.
            const server = await spawn(["empty"]);
            const res = await Promise.all(
               ["p1", "p2", "p3"].map((p) => addPackage(server, p)),
            );
            expect(res.map((r) => r.status)).toEqual([200, 200, 200]);
         });
         expectWithinCap(step);
      });

      it("two environments over one database share its cap", async () => {
         const step = await measure("two environments", async () => {
            const server = await spawn(["empty"], {
               environments: ["e1", "e2"],
            });
            const res = await Promise.all(
               ["e1", "e2"].map((e) =>
                  fetch(`${server.baseUrl}/api/v0/environments/${e}/packages`, {
                     method: "POST",
                     headers: json,
                     body: JSON.stringify({
                        name: "p1",
                        location: packageDirs.p1,
                     }),
                  }),
               ),
            );
            expect(res.map((r) => r.status)).toEqual([200, 200]);
            // One database, one cap, whichever environment asks.
            const status = (await (
               await fetch(`${server.baseUrl}/api/v0/status`)
            ).json()) as {
               databases?: {
                  connections: { environment?: string; connection: string }[];
                  cap: number;
               }[];
            };
            // Both environments' `pg`, in one entry: the cap is per database.
            expect(status.databases).toEqual([
               expect.objectContaining({
                  connections: [
                     { environment: "e1", connection: "pg" },
                     { environment: "e2", connection: "pg" },
                  ],
                  cap: BUDGET.cap,
               }),
            ]);
         });
         expectWithinCap(step);
      });

      it("ten reloads of a published version at once", async () => {
         let baseline = 0;
         const step = await measure("ten reloads", async () => {
            const server = await spawn(["p1"]);
            const loaded = await fetch(`${envUrl(server)}/packages/p1`);
            expect(loaded.status).toBe(200);
            // The startup load's collation probes run after it answers; they
            // are not the reloads'.
            await waitQuiet();
            baseline = parseSessionLog(readLog(), role).sessions.length;
            const res = await Promise.all(
               Array.from({ length: 10 }, () =>
                  fetch(`${envUrl(server)}/packages/p1?reload=true`),
               ),
            );
            expect(res.map((r) => r.status)).toEqual(Array(10).fill(200));
         });
         expectWithinCap(step);
         // Sessions the reloads opened, without the startup load.
         const reloads =
            parseSessionLog(readLog(), role).sessions.length - baseline;
         console.log(`[session budget] ten reloads alone: ${reloads}`);
         // A published version's reload reads nothing from the database, so
         // ten of them at once open no session at all.
         expect(reloads).toBeLessThanOrEqual(
            BUDGET.sessionsTenReloadsOfAVersion,
         );
      });

      it("ten queries at once", async () => {
         const step = await measure("ten queries", async () => {
            const server = await spawn(["p1"]);
            const res = await Promise.all(
               Array.from({ length: 10 }, (_, i) =>
                  fetch(
                     `${envUrl(server)}/packages/p1/models/m${(i % 5) + 1}.malloy/query`,
                     {
                        method: "POST",
                        headers: json,
                        body: JSON.stringify({
                           query: `run: m${(i % 5) + 1}_base -> { aggregate: row_count, total, avg_amount }`,
                        }),
                     },
                  ),
               ),
            );
            expect(res.map((r) => r.status)).toEqual(Array(10).fill(200));
         });
         expectWithinCap(step);
      });

      it("queries proceed while catalog reads saturate their lane", async () => {
         const step = await measure("queries during loads", async () => {
            const server = await spawn(["p1"], { cap: BUDGET.laneCap });
            // Three cold loads read the catalog (the metadata lane) while
            // queries run on the query lane's floor.
            const loads = ["p2", "p3"].map((p) => addPackage(server, p));
            const queries = Array.from({ length: 10 }, (_, i) =>
               fetch(
                  `${envUrl(server)}/packages/p1/models/m${(i % 5) + 1}.malloy/query`,
                  {
                     method: "POST",
                     headers: json,
                     body: JSON.stringify({
                        query: `run: m${(i % 5) + 1}_base -> { aggregate: row_count }`,
                     }),
                  },
               ),
            );
            const answered = await Promise.all(queries);
            expect(answered.map((r) => r.status)).toEqual(Array(10).fill(200));
            expect((await Promise.all(loads)).map((r) => r.status)).toEqual([
               200, 200,
            ]);
         });
         expectWithinCap(step, BUDGET.laneCap);
      });

      it("a connection test proceeds while catalog reads hold their lane", async () => {
         const step = await measure("test during catalog reads", async () => {
            // At the lane cap the catalog lane's ceiling is one session.
            const server = await spawn(["empty"], {
               cap: BUDGET.laneCap,
               env: { PUBLISHER_SESSIONS_WAIT_MS: "1000" },
            });
            // A superuser holds the table, so a `.sql()` schema read of it
            // plans behind the lock and keeps its catalog session until the
            // 5 s lock timeout.
            const blockerUrl = new URL(url!);
            blockerUrl.pathname = `/${database}`;
            const blocker = new Client({
               connectionString: blockerUrl.toString(),
            });
            // Its own session: pg_stat_activity is frozen inside a transaction.
            const watcher = new Client({
               connectionString: blockerUrl.toString(),
            });
            const read = () =>
               fetch(`${envUrl(server)}/connections/pg/sqlSource`, {
                  method: "POST",
                  headers: json,
                  body: JSON.stringify({ sqlStatement: "SELECT * FROM s1.t1" }),
               });
            let reads: Promise<Response>[] = [];
            try {
               await blocker.connect();
               await watcher.connect();
               // The lock is held for the body, and released when it ends.
               await withRolledBackTransaction(
                  (sql) => blocker.query(sql),
                  async () => {
                     await blocker.query(
                        "LOCK TABLE s1.t1 IN ACCESS EXCLUSIVE MODE",
                     );
                     reads = [read(), read()];
                     // Until a read is seen waiting on the lock: it holds the lane.
                     const deadline = Date.now() + 30_000;
                     for (;;) {
                        const { rows } = await watcher.query(
                           "SELECT count(*)::int AS n FROM pg_stat_activity WHERE usename = $1 AND wait_event_type = 'Lock'",
                           [role],
                        );
                        if (rows[0].n > 0) break;
                        if (Date.now() > deadline) {
                           throw new Error("no catalog read ever started");
                        }
                        await new Promise((r) => setTimeout(r, 100));
                     }
                     const test = await fetch(
                        `${server.baseUrl}/api/v0/connections/test`,
                        {
                           method: "POST",
                           headers: json,
                           body: JSON.stringify(connection()),
                        },
                     );
                     expect(test.status).toBe(200);
                     expect(await test.json()).toMatchObject({ status: "ok" });
                  },
               );
            } finally {
               await blocker.end();
               await watcher.end();
            }
            await Promise.allSettled(reads);
         });
         expectWithinCap(step, BUDGET.laneCap);
      });

      it("answers CONNECTION_POOL_EXHAUSTED with its detail once the wait passes", async () => {
         const step = await measure("exhausted", async () => {
            const server = await spawn(["empty"], {
               env: { PUBLISHER_SESSIONS_WAIT_MS: "1000" },
            });
            const sql = (statement: string) =>
               fetch(`${envUrl(server)}/connections/pg/sqlQuery`, {
                  method: "POST",
                  headers: json,
                  body: JSON.stringify({ sqlStatement: statement }),
               });
            // The cap's one session, held until the spec lets it go: the
            // statement waits on an advisory lock a superuser session holds.
            // Advisory locks are per database: the blocker sits in the spec's.
            const blockerUrl = new URL(url!);
            blockerUrl.pathname = `/${database}`;
            const blocker = new Client({
               connectionString: blockerUrl.toString(),
            });
            await blocker.connect();
            await blocker.query("SELECT pg_advisory_lock(424242)");
            let holding: Promise<Response> | undefined;
            try {
               holding = sql("SELECT pg_advisory_lock(424242)");
               // Until the role's session is seen waiting on the lock.
               const deadline = Date.now() + 30_000;
               for (;;) {
                  const { rows } = await blocker.query(
                     "SELECT count(*)::int AS n FROM pg_stat_activity WHERE usename = $1 AND wait_event_type = 'Lock'",
                     [role],
                  );
                  if (rows[0].n > 0) break;
                  if (Date.now() > deadline) {
                     throw new Error("the holding statement never started");
                  }
                  await new Promise((r) => setTimeout(r, 100));
               }
               const refused = await sql("SELECT 1");
               expect(refused.status).toBe(503);
               expect(refused.headers.get("retry-after")).not.toBeNull();
               const body = (await refused.json()) as {
                  reason?: string;
                  pool?: Record<string, unknown>;
               };
               expect(body.reason).toBe("CONNECTION_POOL_EXHAUSTED");
               expect(body.pool).toMatchObject({
                  connection: "pg",
                  lane: "query",
                  cap: BUDGET.cap,
                  inUse: 1,
               });
               expect(Number(body.pool?.waitedMs)).toBeGreaterThanOrEqual(900);
            } finally {
               await blocker.query("SELECT pg_advisory_unlock_all()");
               await blocker.end();
            }
            expect((await holding!).status).toBe(200);
         });
         expectWithinCap(step);
      });

      it("connection routes, the connection test, and a connection edit", async () => {
         const step = await measure("connection routes", async () => {
            const server = await spawn(["empty"]);
            const test = await fetch(
               `${server.baseUrl}/api/v0/connections/test`,
               {
                  method: "POST",
                  headers: json,
                  body: JSON.stringify(connection()),
               },
            );
            expect(test.status).toBe(200);
            // A failed test answers 200 too, with status "failed".
            expect(await test.json()).toMatchObject({ status: "ok" });
            const schemas = await fetch(
               `${envUrl(server)}/connections/pg/schemas`,
            );
            expect(schemas.status).toBe(200);
            const tables = await fetch(
               `${envUrl(server)}/connections/pg/schemas/s1/tables`,
            );
            expect(tables.status).toBe(200);
            const edit = await fetch(`${envUrl(server)}/connections/pg`, {
               method: "PATCH",
               headers: json,
               body: JSON.stringify(connection()),
            });
            expect(edit.status).toBe(200);
            // The edited connection takes over the old one's budget: this
            // read goes through it, under the same cap.
            const after = await fetch(
               `${envUrl(server)}/connections/pg/schemas/s2/tables`,
            );
            expect(after.status).toBe(200);
         });
         expectWithinCap(step);
      });

      it("a busy database: a load fails without hanging, then loads once it frees", async () => {
         const holders: Client[] = [];
         await measure(
            "busy",
            async () => {
               const server = await spawn(["empty"]);
               // The harness takes every session the role may open.
               for (let i = 0; i < BUDGET.roleConnectionLimit; i++) {
                  const c = new Client({
                     host: pg.host,
                     port: pg.port,
                     user: role,
                     password,
                     database,
                     application_name: "session-budget-holder",
                  });
                  await c.connect();
                  holders.push(c);
               }
               const add = (name: string) =>
                  addPackage(server, name, AbortSignal.timeout(90_000));
               const startedAt = Date.now();
               const busy = await add("p1");
               console.log(
                  `[session budget] busy load answered ${busy.status} in ${Date.now() - startedAt} ms`,
               );
               // A busy database answers 503 `database_busy`, not a compile error,
               // and at once: the refused login's cool-down fails the read
               // fast rather than waiting out sessions.waitMs.
               expect(busy.status).toBe(503);
               expect(Date.now() - startedAt).toBeLessThan(5_000);
               for (const c of holders.splice(0)) await c.end();
               expect(busy.headers.get("retry-after")).not.toBeNull();
               // The refused add registered nothing, so the package is added
               // again, as a client would: after the Retry-After it was given
               // (the breaker's cool-down), until the database answers.
               let freed = await add("p1");
               for (let i = 0; freed.status === 503 && i < 10; i++) {
                  const after = Number(freed.headers.get("retry-after") ?? "1");
                  await new Promise((r) => setTimeout(r, after * 1000));
                  freed = await add("p1");
               }
               expect(freed.status).toBe(200);
            },
            { busy: true },
         );
         for (const c of holders) await c.end().catch(() => undefined);
      });

      it("no login was refused outside the busy step", () => {
         expect(refusalsOutsideBusy).toBeLessThanOrEqual(BUDGET.refusals);
      });
   },
);
