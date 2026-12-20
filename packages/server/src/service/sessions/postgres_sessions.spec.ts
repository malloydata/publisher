// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { EventEmitter } from "node:events";
import net from "node:net";
import tls from "node:tls";
import { Client, Query } from "pg";
import QueryStream from "pg-query-stream";
import {
   BrokeredPgPool,
   brokeredPgPool,
   postgresDatabaseKey,
   postgresGroupKey,
   postgresGroupKeyCount,
   postgresTarget,
   retirePostgresGroupKey,
} from "./postgres_sessions";
import { NestedSessionLeaseError, SessionBroker } from "./broker";

const sessionBrokerStatus = () => sessionTotals();
import {
   postgresSessionDriver,
   sendCancel,
   setsCustomSetting,
   mayLeaveCustomSetting,
   statementTextOf,
   type PgSession,
} from "./postgres_sessions";
import { withSessionScope } from "./scope";
import { BUILD_CLIENT_CHECK_SQL, laneSettingsSQL } from "./postgres_sessions";
import { PooledPostgresConnection } from "@malloydata/db-postgres";
import {
   buildEnvironmentMalloyConfig,
   EnvironmentPooledPostgresConnection,
   testConnectionConfig,
} from "../connections/connection";
import * as metrics from "./metrics";
import { logger } from "../../logger";
import { installSettings } from "../../test_helpers/settings_env";
import { isSessionSetupFailure, statementRejection } from "../../errors";
import { sessionTotals } from "../../test_helpers/session_totals";

describe("the database a Postgres connection reaches", () => {
   // The driver fills an omitted port or database from libpq's variables.
   const LIBPQ_DEFAULTS = ["PGDATABASE", "PGPORT"] as const;
   const saved: Partial<Record<string, string>> = {};
   beforeEach(() => {
      for (const name of LIBPQ_DEFAULTS) {
         saved[name] = process.env[name];
         delete process.env[name];
      }
   });
   afterEach(() => {
      for (const name of LIBPQ_DEFAULTS) {
         if (saved[name] === undefined) delete process.env[name];
         else process.env[name] = saved[name];
      }
   });

   it("reads a libpq keyword string as its URI and its fields", () => {
      const expected = { host: "localhost", port: 5433, database: "test" };
      expect(
         postgresTarget({
            connectionString: "host=localhost port=5433 dbname=test user=u",
         }),
      ).toEqual(expected);
      expect(
         postgresTarget({
            connectionString: "postgresql://u@localhost:5433/test",
         }),
      ).toEqual(expected);
      expect(
         postgresTarget({
            host: "localhost",
            port: 5433,
            database: "test",
            user: "u",
         }),
      ).toEqual(expected);
   });

   it("expands a dbname that is itself a connection string, as libpq and DuckDB do", () => {
      expect(
         postgresTarget({
            connectionString:
               "dbname='postgresql://u@inner.example:6543/sales' user=u",
         }),
      ).toEqual({ host: "inner.example", port: 6543, database: "sales" });
      expect(
         postgresTarget({
            connectionString: "dbname='host=inner.example dbname=sales'",
         }),
      ).toMatchObject({ host: "inner.example", database: "sales" });
   });

   it("lets a later keyword win over a nested dbname's, as libpq does", () => {
      expect(
         postgresTarget({
            connectionString:
               "dbname='host=inner port=5432 dbname=sales' host=remote port=6543",
         }),
      ).toEqual({ host: "remote", port: 6543, database: "sales" });
      expect(
         postgresTarget({
            connectionString:
               "host=remote port=6543 dbname='host=inner port=5432 dbname=sales'",
         }),
      ).toEqual({ host: "inner", port: 5432, database: "sales" });
   });

   it("decodes an escape in a bare value, so one database has one key", () => {
      const key = (connectionString: string) =>
         postgresDatabaseKey(postgresTarget({ connectionString }));
      expect(key("host=h dbname=my\\db user=u")).toBe(
         key("host=h dbname=mydb user=u"),
      );
   });

   it("keys a keyword string by hostaddr when it also names a host, as libpq dials it", () => {
      expect(
         postgresTarget({
            connectionString:
               "host=db.example hostaddr=10.0.0.5 port=5432 dbname=d user=u",
         }),
      ).toEqual({ host: "10.0.0.5", port: 5432, database: "d" });
   });

   it("shares one key across a host name's cases, but not a socket path's", () => {
      expect(
         postgresDatabaseKey({ host: "DB.Example", port: 5432, database: "d" }),
      ).toBe(
         postgresDatabaseKey({ host: "db.example", port: 5432, database: "d" }),
      );
      expect(
         postgresDatabaseKey({ host: "/Var/Run", port: 5432, database: "d" }),
      ).not.toBe(
         postgresDatabaseKey({ host: "/var/run", port: 5432, database: "d" }),
      );
   });

   it("reads a long string with no key in linear time", () => {
      const started = performance.now();
      postgresTarget({ connectionString: "a".repeat(50_000) });
      expect(performance.now() - started).toBeLessThan(500);
   });

   it("defaults the database to the login role, as Postgres does", () => {
      expect(postgresTarget({ host: "h", user: "alice" })).toEqual({
         host: "h",
         port: 5432,
         database: "alice",
      });
   });
});

describe("a session group's key", () => {
   it("is forgotten once its group retires, a rotated password with it", () => {
      const before = postgresGroupKeyCount();
      const key = postgresGroupKey(
         { host: "h", user: "u", password: "old-password" },
         undefined,
         "none",
      );
      expect(postgresGroupKeyCount()).toBe(before + 1);
      retirePostgresGroupKey(key);
      expect(postgresGroupKeyCount()).toBe(before);
   });

   it("is kept while another connection with the same login still uses it", async () => {
      const before = postgresGroupKeyCount();
      const login = { host: "h", user: "u", password: "shared-login" };
      const pool = (connectionName: string) =>
         brokeredPgPool({
            connectionName,
            environment: "shared-key",
            clientConfig: login,
            setup: async () => undefined,
         });
      const a = pool("a");
      const b = pool("b");
      expect(postgresGroupKeyCount()).toBe(before + 1);
      await a.end();
      // b's group keeps its key: a size-only edit of b keeps its pools.
      expect(postgresGroupKeyCount()).toBe(before + 1);
      await b.end();
      expect(postgresGroupKeyCount()).toBe(before);
   });
});

describe("a build statement's timeout", () => {
   // The defaults, whatever the shell running the spec sets.
   let restoreDefaults: (() => void) | undefined;
   beforeEach(() => {
      restoreDefaults = installSettings({ env: {} }).restore;
   });
   afterEach(() => restoreDefaults?.());

   it("is sessions.buildStatementTimeoutMs, 60 min, or the connection's own, higher or lower", () => {
      expect(laneSettingsSQL("build", "b", undefined)).toContain(
         "SET statement_timeout = 3600000",
      );
      expect(
         laneSettingsSQL("build", "b", undefined, undefined, 7_200_000),
      ).toContain("SET statement_timeout = 7200000");
      expect(
         laneSettingsSQL("build", "b", undefined, undefined, 1_000),
      ).toContain("SET statement_timeout = 1000");
      // statementTimeoutMilliseconds still wins when lower.
      expect(
         laneSettingsSQL("build", "b", 500, undefined, 7_200_000),
      ).toContain("SET statement_timeout = 500");
      // 0 sets none.
      expect(
         laneSettingsSQL("build", "b", undefined, undefined, 0),
      ).not.toContain("statement_timeout");
   });
});

describe("a build session's client check", () => {
   let restoreDefaults: (() => void) | undefined;
   beforeEach(() => {
      restoreDefaults = installSettings({ env: {} }).restore;
   });
   afterEach(() => restoreDefaults?.());

   /** A client that records what it is sent, and refuses the client check with `refusal`. */
   function recordingClient(refusal?: string) {
      const sent: string[] = [];
      const client = {
         query: async (sql: string) => {
            sent.push(sql);
            if (refusal && sql === BUILD_CLIENT_CHECK_SQL) {
               throw Object.assign(new Error("refused"), { code: refusal });
            }
            return { rows: [] };
         },
      } as unknown as Client;
      return { sent, session: { client, broken: false, closed: false } };
   }

   const driver = () =>
      postgresSessionDriver({ clientConfig: {}, setup: async () => undefined });

   it("is set on a session lent to the build lane, after its settings, and on no other lane", async () => {
      const d = driver();
      const build = recordingClient();
      await d.lend(build.session, "build", "build/run-1");
      expect(build.sent).toEqual([
         laneSettingsSQL("build", "build/run-1", undefined),
         "SET client_connection_check_interval = 10000",
      ]);
      for (const lane of ["query", "metadata"] as const) {
         const other = recordingClient();
         await d.lend(other.session, lane, "p");
         expect(other.sent).not.toContain(BUILD_CLIENT_CHECK_SQL);
      }
   });

   it("is not asked again once the database refuses it, and its refusal costs the build nothing", async () => {
      const d = driver();
      const old = recordingClient("42704");
      await d.lend(old.session, "build", "b");
      const next = recordingClient();
      await d.lend(next.session, "build", "b");
      expect(old.sent).toContain(BUILD_CLIENT_CHECK_SQL);
      expect(next.sent).toEqual([laneSettingsSQL("build", "b", undefined)]);
   });

   it("fails the lend as the session's own when the connection breaks during it, so the broker replaces the session", async () => {
      const d = driver();
      // The connection's own error: no SQLSTATE.
      const lost = recordingClient();
      lost.session.client = {
         query: async (sql: string) => {
            if (sql === BUILD_CLIENT_CHECK_SQL) {
               throw new Error("Connection terminated unexpectedly");
            }
            return { rows: [] };
         },
      } as unknown as Client;
      const err = await d
         .lend(lost.session, "build", "b")
         .catch((e: unknown) => e);
      expect(isSessionSetupFailure(err)).toBe(true);
   });

   it("fails the lend when the backend is terminated during it, before the client hears the connection close", async () => {
      // pg_terminate_backend: 57P01 reaches the statement first, and the
      // session's `error` and `end` come after, so `broken` is still false.
      const d = driver();
      const terminated = recordingClient("57P01");
      const err = await d
         .lend(terminated.session, "build", "b")
         .catch((e: unknown) => e);
      expect(terminated.session.broken).toBe(false);
      expect(isSessionSetupFailure(err)).toBe(true);
      // Not a refusal of the setting: the next session is asked again.
      const next = recordingClient();
      await d.lend(next.session, "build", "b");
      expect(next.sent).toContain(BUILD_CLIENT_CHECK_SQL);
   });

   it("lets another database answer leave the session lent, and asks again next time", async () => {
      const d = driver();
      const denied = recordingClient("42501");
      await d.lend(denied.session, "build", "b");
      const next = recordingClient();
      await d.lend(next.session, "build", "b");
      expect(next.sent).toContain(BUILD_CLIENT_CHECK_SQL);
   });
});

describe("a cancel request over TLS", () => {
   it("verifies an IP-literal host and keeps the client key, as pg's own upgrade does", async () => {
      // Answers the SSLRequest with "S", as a TLS-taking Postgres does.
      const server = net.createServer((socket) => {
         socket.once("data", () => socket.write("S"));
      });
      await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
      const port = (server.address() as net.AddressInfo).port;
      const seen: tls.ConnectionOptions[] = [];
      const upgrade = spyOn(tls, "connect").mockImplementation(((
         options: tls.ConnectionOptions,
      ) => {
         seen.push(options);
         options.socket?.destroy();
         const fake = new EventEmitter();
         Object.assign(fake, {
            destroy: () => undefined,
            end: () => undefined,
         });
         queueMicrotask(() => fake.emit("close"));
         return fake;
      }) as never);
      try {
         const ssl: Record<string, unknown> = { rejectUnauthorized: true };
         // pg keeps the key off the object's own enumerable fields.
         Object.defineProperty(ssl, "key", { value: "KEY", enumerable: false });
         await sendCancel({
            processID: 1,
            secretKey: 2,
            host: "127.0.0.1",
            port,
            ssl,
         } as never);
         expect(seen).toHaveLength(1);
         expect(seen[0].host).toBe("127.0.0.1");
         expect(seen[0].servername).toBeUndefined();
         expect(seen[0].key).toBe("KEY");
      } finally {
         upgrade.mockRestore();
         server.close();
      }
   });
});

describe("a statement that sets a custom setting", () => {
   it.each([
      ["SELECT set_config('app.tenant', '7', false)", true],
      ["SET app.tenant = '7'", true],
      ["SET SESSION app.tenant TO '7'", true],
      ['SET LOCAL "app"."tenant" = 1', true],
      ["SELECT \"set_config\"('review_probe.key', '17', false)", true],
      ["SET /* note */ app.example = 'yes'", true],
      ["SET search_path = public", false],
      ["SELECT a.b FROM t AS a", false],
   ])("%s: %p", (sql, sets) => {
      expect(setsCustomSetting(sql)).toBe(sets);
   });
});

describe("the SQL a query argument carries", () => {
   it("reads a string, a config, a Query and a row stream's cursor", () => {
      const sql = "SELECT 1";
      expect(statementTextOf(sql)).toBe(sql);
      expect(statementTextOf({ text: sql })).toBe(sql);
      expect(statementTextOf(new Query(sql))).toBe(sql);
      expect(statementTextOf(new QueryStream(sql))).toBe(sql);
      expect(statementTextOf(undefined)).toBeUndefined();
   });

   it("counts an object whose SQL cannot be read as leaving a setting", () => {
      expect(mayLeaveCustomSetting({ submit: () => undefined })).toBe(true);
      expect(mayLeaveCustomSetting("SELECT 1")).toBe(false);
      expect(mayLeaveCustomSetting(new QueryStream("SELECT 1"))).toBe(false);
      expect(
         mayLeaveCustomSetting(
            new QueryStream("SELECT set_config('a.b', 'x', false)"),
         ),
      ).toBe(true);
   });
});

describe("a Postgres login", () => {
   it("gives up on an address that accepts and never answers", async () => {
      // Accepts the socket, never speaks: a blackholed database.
      const silent = net.createServer(() => undefined);
      await new Promise<void>((r) => silent.listen(0, "127.0.0.1", r));
      const port = (silent.address() as net.AddressInfo).port;
      try {
         const driver = postgresSessionDriver({
            clientConfig: { host: "127.0.0.1", port, user: "u", database: "d" },
            setup: async () => undefined,
            connectTimeoutMs: 200,
         });
         const started = Date.now();
         const err = await driver.open().catch((e: Error) => e);
         expect(err).toBeInstanceOf(Error);
         // It waited for the connect timeout, not an early refusal.
         expect(Date.now() - started).toBeGreaterThanOrEqual(150);
         expect(Date.now() - started).toBeLessThan(5_000);
         expect((err as Error).message).toMatch(/timeout/i);
      } finally {
         silent.close();
      }
   });
});

describe("a session's setup that fails (#2664)", () => {
   // A code the caller's own SELECT can raise too; raised by setup, it is the
   // connection's, never answered 400 as the statement's.
   const pgError = () =>
      Object.assign(new Error('syntax error at or near "SETT"'), {
         code: "42601",
         severity: "ERROR",
      });
   const failingClient = () =>
      ({
         query: async () => {
            throw pgError();
         },
      }) as unknown as Client;

   it("marks a lane-settings failure as the session's", async () => {
      const driver = postgresSessionDriver({
         clientConfig: {},
         setup: async () => undefined,
      });
      const session: PgSession = {
         client: failingClient(),
         broken: false,
         closed: false,
      };
      const err = await driver
         .lend(session, "query", "p")
         .catch((e: unknown) => e);
      expect(isSessionSetupFailure(err)).toBe(true);
      expect(statementRejection(err)).toBeUndefined();
   });

   it("marks a setup failure after a login as the session's", async () => {
      // The login answers; the connection's setup on it then fails.
      const connect = spyOn(Client.prototype, "connect").mockResolvedValue(
         undefined as never,
      );
      const end = spyOn(Client.prototype, "end").mockResolvedValue(
         undefined as never,
      );
      try {
         const driver = postgresSessionDriver({
            clientConfig: {},
            setup: async () => {
               throw pgError();
            },
         });
         const err = await driver.open().catch((e: unknown) => e);
         expect(connect).toHaveBeenCalled();
         expect((err as Error).message).toBe('syntax error at or near "SETT"');
         expect(isSessionSetupFailure(err)).toBe(true);
         expect(statementRejection(err)).toBeUndefined();
      } finally {
         connect.mockRestore();
         end.mockRestore();
      }
   });

   it("marks a reset's setup failure as the session's", async () => {
      let calls = 0;
      const client = {
         // ROLLBACK and DISCARD ALL answer; the setup after them fails.
         query: async () => {
            calls++;
            return { rows: [] };
         },
      } as unknown as Client;
      const driver = postgresSessionDriver({
         clientConfig: {},
         setup: async () => {
            throw pgError();
         },
      });
      const err = await driver
         .reset({ client, broken: false, closed: false })
         .catch((e: unknown) => e);
      expect(calls).toBe(2);
      expect(isSessionSetupFailure(err)).toBe(true);
   });

   it("marks the connection's setup, which Malloy runs ahead of each statement, as the session's", async () => {
      const connection = new EnvironmentPooledPostgresConnection({
         name: "pg_setup_fails",
         connectionString: "postgres://u@127.0.0.1:1/d",
      });
      try {
         const err = await connection
            .connectionSetup(failingClient())
            .catch((e: unknown) => e);
         expect((err as Error).message).toBe('syntax error at or near "SETT"');
         expect(isSessionSetupFailure(err)).toBe(true);
         expect(statementRejection(err)).toBeUndefined();
      } finally {
         await connection.close();
      }
   });
});

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!url)("a brokered Postgres statement", () => {
   // The default timeouts, whatever the shell running the spec sets.
   let restoreDefaults: (() => void) | undefined;
   beforeEach(() => {
      restoreDefaults = installSettings({ env: {} }).restore;
   });
   afterEach(() => restoreDefaults?.());

   it("checks for a gone client on a build session, and not on a query session", async () => {
      const d = postgresSessionDriver({
         clientConfig: { connectionString: url },
         setup: async () => undefined,
      });
      const build = await d.open();
      const query = await d.open();
      try {
         await d.lend(build, "build", "build/run-1");
         await d.lend(query, "query", "q");
         const shown = async (session: PgSession) =>
            (
               await session.client.query(
                  "SHOW client_connection_check_interval",
               )
            ).rows[0].client_connection_check_interval;
         expect(await shown(build)).toBe("10s");
         expect(await shown(query)).toBe("0");
      } finally {
         d.close(build);
         d.close(query);
      }
   });

   it("tells a build's scope which backend runs its statement, before the statement is sent", async () => {
      const d = postgresSessionDriver({
         clientConfig: { connectionString: url },
         setup: async () => undefined,
      });
      const session = await d.open();
      try {
         const told: {
            pid: number;
            backendStart: string;
            applicationName: string;
         }[] = [];
         await withSessionScope(
            {
               onBuildSession: async (backend) => {
                  told.push(backend);
               },
            },
            () => d.lend(session, "build", "build/run-9"),
         );
         const own = (
            await session.client.query(
               "SELECT pg_backend_pid() AS pid, backend_start::text AS start FROM pg_stat_activity WHERE pid = pg_backend_pid()",
            )
         ).rows[0] as { pid: number; start: string };
         expect(told).toEqual([
            {
               pid: own.pid,
               backendStart: own.start,
               applicationName: "malloy-publisher/build/build/run-9",
            },
         ]);
         // A query session tells no one.
         await withSessionScope(
            {
               onBuildSession: async () => {
                  throw new Error("never told");
               },
            },
            () => d.lend(session, "query", "q"),
         );
         // A scope that does not take it fails the statement unsent.
         await expect(
            withSessionScope(
               {
                  onBuildSession: async () => {
                     throw new Error("store refused");
                  },
               },
               () => d.lend(session, "build", "build/run-9"),
            ),
         ).rejects.toThrow(/store refused/);
      } finally {
         d.close(session);
      }
   });

   it("is cancelled on the database when its scope aborts, and its session destroyed", async () => {
      const broker = new SessionBroker(() => ({
         queryPoolSize: 2,
         buildPoolSize: 2,
         total: 64,
         waitMs: 5_000,
         queueMax: 10,
         idleMs: 10_000,
         maxLifetimeMs: 0,
         loginsPerSecond: 100,
         loginBurst: 100,
         breaker: true,
      }));
      const member = broker.register<PgSession>({
         groupKey: "g",
         connectionName: "pg",
         reuse: true,
         driver: postgresSessionDriver({
            clientConfig: { connectionString: url },
            setup: async () => undefined,
         }),
      });
      const pool = new BrokeredPgPool(member);
      const watcher = new Client({ connectionString: url });
      await watcher.connect();
      try {
         const controller = new AbortController();
         const marker = `cancel_spec_${process.pid}_${Date.now()}`;
         const running = async () =>
            (
               await watcher.query(
                  "SELECT pid FROM pg_stat_activity WHERE state = 'active' AND query LIKE $1 AND pid <> pg_backend_pid()",
                  [`%${marker}%`],
               )
            ).rows.map((r: { pid: number }) => r.pid);
         const sleeping = withSessionScope({ signal: controller.signal }, () =>
            pool.query(`SELECT pg_sleep(30) AS ${marker}`),
         ).catch((err: { code?: string }) => err);
         // Aborted only once the statement runs on the database.
         let pids: number[] = [];
         const until = Date.now() + 5_000;
         while (pids.length === 0 && Date.now() < until) {
            pids = await running();
            if (pids.length === 0) await new Promise((r) => setTimeout(r, 20));
         }
         expect(pids).toHaveLength(1);
         const started = Date.now();
         controller.abort();
         const err = (await sleeping) as { code?: string; message?: string };
         // Cancelled by the server (57014), or the session closed under it.
         expect(Date.now() - started).toBeLessThan(5_000);
         expect(err).toBeInstanceOf(Error);
         // The statement stopped on the database, not only for the caller.
         expect(await running()).toEqual([]);
         // A fresh session for the next statement: the cancelled one is gone.
         const next = (await pool.query("SELECT pg_backend_pid() AS pid")) as {
            rows: { pid: number }[];
         };
         expect(next.rows[0].pid).not.toBe(pids[0]);
      } finally {
         await watcher.end();
         await pool.end();
      }
   });

   it("ends a row stream whose statement ignores the cancel once its session is closed, and gives its lease back", async () => {
      const broker = new SessionBroker(
         () => ({
            queryPoolSize: 2,
            buildPoolSize: 2,
            total: 64,
            waitMs: 5_000,
            queueMax: 10,
            idleMs: 10_000,
            maxLifetimeMs: 0,
            loginsPerSecond: 100,
            loginBurst: 100,
            breaker: true,
         }),
         undefined,
         undefined,
         { roundTripMs: 50 },
      );
      const driver = postgresSessionDriver({
         clientConfig: { connectionString: url },
         setup: async () => undefined,
      });
      const member = broker.register<PgSession>({
         groupKey: "ignores-cancel",
         connectionName: "pg",
         reuse: true,
         // The statement never hears of the cancel: only the close after
         // the broker's round trip can stop it.
         driver: { ...driver, cancel: async () => undefined },
      });
      const pool = new BrokeredPgPool(member);
      class OverBroker extends PooledPostgresConnection {
         async getPool() {
            return pool as never;
         }
      }
      const connection = new OverBroker({ name: "pg" });
      const controller = new AbortController();
      const watcher = new Client({ connectionString: url });
      await watcher.connect();
      const marker = `ignored_cancel_${process.pid}_${Date.now()}`;
      try {
         const reading = withSessionScope(
            { signal: controller.signal },
            async () => {
               for await (const row of connection.runSQLStream(
                  `SELECT pg_sleep(30) AS ${marker}`,
               )) {
                  void row;
               }
            },
         ).then(
            () => "ended",
            (err: unknown) => err,
         );
         // Aborted only once the statement runs on the database.
         const running = async () =>
            (
               await watcher.query(
                  "SELECT 1 FROM pg_stat_activity WHERE state = 'active' AND query LIKE $1 AND pid <> pg_backend_pid()",
                  [`%${marker}%`],
               )
            ).rows.length;
         const until = Date.now() + 5_000;
         while ((await running()) === 0 && Date.now() < until) {
            await new Promise((r) => setTimeout(r, 20));
         }
         expect(await running()).toBe(1);
         expect(sessionTotals(broker)[0]?.inUse).toBe(1);
         const started = Date.now();
         controller.abort();
         const outcome = await Promise.race([
            reading,
            new Promise((r) => setTimeout(() => r("hung"), 3_000)),
         ]);
         expect(outcome).toBeInstanceOf(Error);
         expect(Date.now() - started).toBeLessThan(3_000);
         // The stream's release gave the lease back.
         expect(sessionTotals(broker)[0]?.inUse).toBe(0);
      } finally {
         await watcher.end();
         // A lease never given back would hold the pool's end for good.
         await Promise.race([
            pool.end(),
            new Promise((r) => setTimeout(r, 2_000)),
         ]);
      }
   }, 20_000);

   it("keeps a catalog read's lane timeout when a .sql() read runs the setup again", async () => {
      class Exposed extends EnvironmentPooledPostgresConnection {
         schemaReadClient() {
            return this.getClient();
         }
      }
      const connection = new Exposed({
         name: "pg_lane_timeout",
         connectionString: url!,
         setupSQL: "SET statement_timeout = 600000",
         sessions: { statementTimeoutMs: 600_000 },
      });
      try {
         const client = await connection.schemaReadClient();
         await client.connect();
         try {
            // As Malloy's .sql() schema read does, on the session it was lent.
            await connection.connectionSetup(client);
            const { rows } = await client.query(
               "SELECT current_setting('statement_timeout') AS t",
            );
            expect(rows).toEqual([{ t: "30s" }]);
         } finally {
            await client.end();
         }
      } finally {
         await connection.close();
      }
   });

   it("runs a .sql() schema read read-only, with the catalog timeouts, behind a transaction-mode pooler", async () => {
      class Exposed extends EnvironmentPooledPostgresConnection {
         schemaReadClient() {
            return this.getClient();
         }
      }
      const connection = new Exposed({
         name: "pg_pooler_schema",
         connectionString: url!,
         sessions: { pooler: "transaction" },
      });
      try {
         const client = await connection.schemaReadClient();
         await client.connect();
         try {
            const { rows } = await client.query(
               "SELECT current_setting('transaction_read_only') AS ro, current_setting('statement_timeout') AS st",
            );
            expect(rows).toEqual([{ ro: "on", st: "30s" }]);
         } finally {
            await client.end();
         }
      } finally {
         await connection.close();
      }
   });

   it("runs no per-session setup behind a transaction-mode pooler, and says so once", async () => {
      const warnings = spyOn(logger, "warn");
      const connection = new EnvironmentPooledPostgresConnection({
         name: "pg_pooler_setup",
         connectionString: url!,
         setupSQL: "SET TIME ZONE 'Pacific/Chatham'",
         sessions: { pooler: "transaction" },
      });
      try {
         const tz = async () =>
            (
               await connection.runSQL(
                  "SELECT row_to_json(t) AS row FROM (SELECT current_setting('TimeZone') AS tz) t",
               )
            ).rows[0] as { tz: string };
         expect((await tz()).tz).not.toBe("Pacific/Chatham");
         expect((await tz()).tz).not.toBe("Pacific/Chatham");
         const named = warnings.mock.calls.filter(([message]) =>
            String(message).includes(
               "'pg_pooler_setup' is behind a transaction-mode pooler",
            ),
         );
         expect(named).toHaveLength(1);
      } finally {
         warnings.mockRestore();
         await connection.close();
      }
   });

   it("runs a catalog read read-only behind a transaction-mode pooler, whose sessions get no lane settings", async () => {
      const connection = new EnvironmentPooledPostgresConnection({
         name: "pg_pooler_ro",
         connectionString: url!,
         sessions: { pooler: "transaction" },
      });
      try {
         const readOnly = async (lane: "metadata" | "query") =>
            (
               await withSessionScope({ lane, path: "collation" }, () =>
                  connection.runSQL(
                     "SELECT row_to_json(t) AS row FROM (SELECT current_setting('transaction_read_only') AS ro, current_setting('statement_timeout') AS st, current_setting('lock_timeout') AS lt) t",
                  ),
               )
            ).rows[0];
         // Read-only, with the catalog read's own timeouts.
         expect(await readOnly("metadata")).toEqual({
            ro: "on",
            st: "30s",
            lt: "5s",
         });
         // A query's statement is not wrapped.
         expect((await readOnly("query")).ro).toBe("off");
      } finally {
         await connection.close();
      }
   });

   it("destroys a .sql() schema-read session whose statement was cancelled", async () => {
      class Exposed extends EnvironmentPooledPostgresConnection {
         schemaReadClient() {
            return this.getClient();
         }
      }
      const connection = new Exposed({
         name: "pg_schema_cancel",
         connectionString: url!,
      });
      try {
         const pidOf = async (client: Client) =>
            Number(
               (await client.query("SELECT pg_backend_pid() AS pid")).rows[0]
                  .pid,
            );
         const first = await connection.schemaReadClient();
         await first.connect();
         let before: number;
         try {
            before = await pidOf(first);
            await first.query("SET statement_timeout = 50");
            const err = await first
               .query("SELECT pg_sleep(2)")
               .catch((e: { code?: string }) => e);
            expect((err as { code?: string }).code).toBe("57014");
         } finally {
            await first.end();
         }
         const second = await connection.schemaReadClient();
         await second.connect();
         try {
            expect(await pidOf(second)).not.toBe(before);
         } finally {
            await second.end();
         }
      } finally {
         await connection.close();
      }
   });

   it("closes a session that set a custom setting, so the next borrower reads null, not ''", async () => {
      const broker = new SessionBroker(() => ({
         queryPoolSize: 2,
         buildPoolSize: 2,
         total: 64,
         waitMs: 5_000,
         queueMax: 10,
         idleMs: 10_000,
         maxLifetimeMs: 0,
         loginsPerSecond: 100,
         loginBurst: 100,
         breaker: true,
      }));
      const pool = new BrokeredPgPool(
         broker.register<PgSession>({
            groupKey: "g",
            connectionName: "pg",
            reuse: true,
            driver: postgresSessionDriver({
               clientConfig: { connectionString: url },
               setup: async () => undefined,
            }),
         }),
      );
      try {
         await pool.query("SELECT set_config('left.behind', 'yes', false)");
         // Its reset ends; the next statement finds a session of its own.
         await new Promise((r) => setTimeout(r, 100));
         const next = (await pool.query(
            "SELECT current_setting('left.behind', true) AS custom",
         )) as { rows: { custom: string | null }[] };
         expect(next.rows[0].custom).toBeNull();
      } finally {
         await pool.end();
      }
   });

   it("closes a session whose row stream set a custom setting", async () => {
      const broker = new SessionBroker(() => ({
         queryPoolSize: 1,
         buildPoolSize: 2,
         total: 64,
         waitMs: 5_000,
         queueMax: 10,
         idleMs: 10_000,
         maxLifetimeMs: 0,
         loginsPerSecond: 100,
         loginBurst: 100,
         breaker: true,
      }));
      const pool = new BrokeredPgPool(
         broker.register<PgSession>({
            groupKey: "g",
            connectionName: "pg",
            reuse: true,
            driver: postgresSessionDriver({
               clientConfig: { connectionString: url },
               setup: async () => undefined,
            }),
         }),
      );
      try {
         const client = await pool.connect();
         let streamedPid: number | undefined;
         try {
            // The raw-SQL route streams rows this way.
            const stream = client.query(
               new QueryStream(
                  "SELECT set_config('left.behind', 'yes', false), pg_backend_pid() AS pid",
               ),
            ) as unknown as AsyncIterable<{ pid: number }>;
            for await (const row of stream) streamedPid = row.pid;
         } finally {
            client.release();
         }
         await new Promise((r) => setTimeout(r, 100));
         const next = (await pool.query(
            "SELECT current_setting('left.behind', true) AS custom, pg_backend_pid() AS pid",
         )) as { rows: { custom: string | null; pid: number }[] };
         expect(streamedPid).toBeDefined();
         expect(next.rows[0].pid).not.toBe(streamedPid);
         expect(next.rows[0].custom).toBeNull();
      } finally {
         await pool.end();
      }
   });

   it("resets everything a caller left on a session, on the same backend", async () => {
      const driver = postgresSessionDriver({
         clientConfig: { connectionString: url },
         // A setup the server's default would not give, so a reset that
         // skipped it shows.
         setup: async (client) => {
            await client.query("SET TIME ZONE 'Pacific/Chatham'");
         },
      });
      const session = await driver.open();
      const c = session.client;
      const role = `reset_spec_${process.pid}`;
      try {
         // The login's own defaults, which a reset restores: the role's
         // search_path, say, not the server's.
         const { pid, login, searchPath, readOnly } = (
            await c.query(
               "SELECT pg_backend_pid() AS pid, current_user AS login, current_setting('search_path') AS \"searchPath\", current_setting('default_transaction_read_only') AS \"readOnly\"",
            )
         ).rows[0];
         await c.query(`DROP ROLE IF EXISTS ${role}`);
         await c.query(`CREATE ROLE ${role} NOLOGIN`);
         // Everything a caller can leave behind on its session.
         await c.query("SET search_path = nowhere");
         await c.query("SET TIME ZONE 'UTC'");
         await c.query("CREATE TEMP TABLE left_behind (x int)");
         await c.query("PREPARE left_plan AS SELECT 1");
         await c.query("SELECT pg_advisory_lock(4242)");
         await c.query("LISTEN left_channel");
         await c.query("BEGIN");
         await c.query("DECLARE left_cursor CURSOR WITH HOLD FOR SELECT 1");
         await c.query("COMMIT");
         await c.query("SET default_transaction_read_only = on");
         await c.query(`SET ROLE ${role}`);
         await c.query("BEGIN");
         await c.query("SELECT 1");

         await driver.reset(session);

         const { rows } = await c.query(`SELECT
            pg_backend_pid() AS pid,
            current_user AS who,
            current_setting('TimeZone') AS tz,
            current_setting('search_path') AS search_path,
            to_regclass('pg_temp.left_behind') IS NULL AS no_temp,
            (SELECT count(*)::int FROM pg_prepared_statements) AS prepared,
            (SELECT count(*)::int FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()) AS advisory,
            (SELECT count(*)::int FROM pg_listening_channels()) AS listening,
            (SELECT count(*)::int FROM pg_cursors) AS cursors,
            current_setting('default_transaction_read_only') AS read_only,
            now() = statement_timestamp() AS no_open_transaction`);
         expect(rows[0]).toEqual({
            pid,
            who: login,
            tz: "Pacific/Chatham",
            search_path: searchPath,
            no_temp: true,
            prepared: 0,
            advisory: 0,
            listening: 0,
            cursors: 0,
            read_only: readOnly,
            no_open_transaction: true,
         });
      } finally {
         driver.close(session);
         const cleanup = new Client({ connectionString: url });
         await cleanup.connect();
         await cleanup
            .query(`DROP ROLE IF EXISTS ${role}`)
            .catch(() => undefined);
         await cleanup.end();
      }
   });

   it("refuses a second lease to a caller holding one from connect(), until it gives it back", async () => {
      const broker = new SessionBroker(() => ({
         queryPoolSize: 2,
         buildPoolSize: 2,
         total: 64,
         waitMs: 1_000,
         queueMax: 10,
         idleMs: 10_000,
         maxLifetimeMs: 0,
         loginsPerSecond: 100,
         loginBurst: 100,
         breaker: true,
      }));
      const pool = new BrokeredPgPool(
         broker.register<PgSession>({
            groupKey: "g",
            connectionName: "pg",
            reuse: true,
            driver: postgresSessionDriver({
               clientConfig: { connectionString: url },
               setup: async () => undefined,
            }),
         }),
      );
      try {
         await withSessionScope({}, async () => {
            const held = await pool.connect();
            try {
               const nested = await pool
                  .query("SELECT 1")
                  .catch((e: Error) => e);
               expect(nested).toBeInstanceOf(NestedSessionLeaseError);
            } finally {
               held.release();
            }
            const after = await pool.query("SELECT 1 AS one");
            expect((after as { rows: unknown[] }).rows).toEqual([{ one: 1 }]);
         });
      } finally {
         await pool.end();
      }
   });

   it("logs a connection test in fresh, though the live connection holds an idle session", async () => {
      const parsed = new URL(url!);
      const pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         databaseName: parsed.pathname.slice(1) || "postgres",
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      const live = buildEnvironmentMalloyConfig(
         [{ name: "pg_live_probe", type: "postgres", postgresConnection: pg }],
         "/tmp",
      );
      const logins = spyOn(metrics, "recordSessionLogin");
      try {
         const connection =
            (await live.malloyConfig.connections.lookupConnection(
               "pg_live_probe",
            )) as unknown as EnvironmentPooledPostgresConnection;
         await connection.runSQL("SELECT 1");
         const idleOpen = () =>
            sessionBrokerStatus().find((d) =>
               d.connections.some((c) => c.connection === "pg_live_probe"),
            )?.open;
         // The live connection's session sits idle in its pool.
         expect(idleOpen()).toBe(1);
         logins.mockClear();
         const result = await testConnectionConfig({
            name: "pg_probe_fresh",
            type: "postgres",
            postgresConnection: pg,
         });
         expect(result.status).toBe("ok");
         // The test logged in itself, rather than borrow the idle session.
         expect(
            logins.mock.calls.filter(([, outcome]) => outcome === "ok"),
         ).toHaveLength(1);
         // And its session was closed after: only the live one is open.
         expect(idleOpen()).toBe(1);
      } finally {
         logins.mockRestore();
         await live.releaseConnections();
      }
   });

   it("cancels a build statement past its timeout on the database, and destroys its session", async () => {
      const connection = new EnvironmentPooledPostgresConnection({
         name: "pg_build_timeout",
         connectionString: url!,
         sessions: { buildStatementTimeoutMs: 300 },
      });
      try {
         const pidOf = async () =>
            Number(
               (
                  await connection.runSQL(
                     "SELECT row_to_json(t) AS row FROM (SELECT pg_backend_pid() AS pid) t",
                  )
               ).rows[0].pid,
            );
         const err = await withSessionScope(
            { lane: "build", path: "build" },
            async () => {
               const before = await pidOf();
               const failed = await connection
                  .runSQL(
                     "SELECT row_to_json(t) AS row FROM (SELECT pg_sleep(5)::text AS s) t",
                  )
                  .catch((e: { code?: string }) => e);
               return { before, failed };
            },
         );
         expect((err.failed as { code?: string }).code).toBe("57014");
         // The cancelled session was destroyed: the next is another backend.
         const after = await withSessionScope(
            { lane: "build", path: "build" },
            pidOf,
         );
         expect(after).not.toBe(err.before);
      } finally {
         await connection.close();
      }
   });
});

describe.skipIf(!url)(
   "a connection's catalog connection on a real Postgres (f)",
   () => {
      let restoreDefaults: (() => void) | undefined;
      beforeEach(() => {
         restoreDefaults = installSettings({ env: {} }).restore;
      });
      afterEach(() => restoreDefaults?.());

      it("logs in as the connection does, with its setup, and closes in its drain", async () => {
         const token = `${process.pid}_${Date.now()}`;
         const role = `catalog_role_${token}`;
         const admin = new Client({ connectionString: url });
         await admin.connect();
         await admin.query(`CREATE ROLE ${role} LOGIN PASSWORD 'pw'`);
         const at = new URL(url!);
         at.username = role;
         at.password = "pw";
         const connection = new EnvironmentPooledPostgresConnection({
            name: `pg_catalog_${token}`,
            connectionString: at.toString(),
            setupSQL: "SET search_path TO catalog_spec_schema, public",
         });
         const read = `SELECT row_to_json(t) AS row FROM (SELECT current_user AS u, current_setting('search_path') AS sp, current_setting('application_name') AS app, current_setting('transaction_read_only') AS ro, inet_server_port() AS port) t`;
         try {
            const query = (await connection.runSQL(read)).rows[0] as Record<
               string,
               unknown
            >;
            const catalog = (
               await withSessionScope(
                  { lane: "metadata", path: "schema" },
                  () => connection.runSQL(read),
               )
            ).rows[0] as Record<string, unknown>;
            // The same login and setup, through the same endpoint.
            expect(catalog.u).toBe(role);
            expect(catalog.sp).toBe(query.sp);
            expect(String(catalog.sp)).toContain("catalog_spec_schema");
            expect(catalog.port).toBe(query.port);
            // Its own session, read-only, named as a catalog read.
            expect(catalog.app).toBe("malloy-publisher/catalog/schema");
            expect(catalog.ro).toBe("on");
            expect(query.app).toBe("malloy-publisher/query/query");
         } finally {
            await connection.close();
         }
         // The drain closed every session of both, the catalog connection's too.
         // A backend leaves pg_stat_activity a moment after its client closes,
         // so wait for the count to settle rather than read it once.
         let open = -1;
         for (let tries = 0; tries < 50; tries++) {
            const { rows } = await admin.query(
               "SELECT count(*)::int AS n FROM pg_stat_activity WHERE usename = $1",
               [role],
            );
            open = rows[0].n;
            if (open === 0) break;
            await new Promise((resolve) => setTimeout(resolve, 50));
         }
         expect(open).toBe(0);
         await admin.query(`DROP ROLE ${role}`);
         await admin.end();
      });
   },
);

describe("a connection test's member behind a transaction-mode pooler (phase 3)", () => {
   it("still takes a login token, where the connection's own members skip the bucket", async () => {
      // On the prototype, as probe_member.spec.ts does: a spy on the
      // instance would leave an own property that shadows later spies.
      const register = spyOn(SessionBroker.prototype, "register");
      try {
         const base = {
            connectionName: "pg_pooler_probe",
            clientConfig: { host: "127.0.0.1", port: 1, database: "d" },
            setup: async () => undefined,
            pooler: "transaction" as const,
         };
         const live = brokeredPgPool(base);
         const test = brokeredPgPool({ ...base, probe: true });
         const specs = register.mock.calls.map(([spec]) => spec);
         const probeSpec = specs.find((spec) => spec.probe);
         const liveSpecs = specs.filter((spec) => !spec.probe);
         expect(probeSpec).toBeDefined();
         expect(probeSpec).not.toHaveProperty("loginRateExempt");
         expect(liveSpecs.length).toBeGreaterThan(0);
         for (const spec of liveSpecs) expect(spec.loginRateExempt).toBe(true);
         await live.end();
         await test.end();
      } finally {
         register.mockRestore();
      }
   });
});
