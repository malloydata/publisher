// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import { EventEmitter } from "node:events";
import { createRequire } from "node:module";
import type { Request as TdsRequest } from "tedious";
import { settings } from "../../settings";
import { internalErrorToHttpError, QueryTimeoutError } from "../../errors";
import {
   isDatabaseStatementTimeout,
   runWithQueryTimeout,
} from "../../query_timeout";
import {
   classifyDriverError,
   isCredentialRejection,
} from "../../driver_errors";
import {
   buildEnvironmentMalloyConfig,
   testConnectionConfig,
} from "../connection";
import { EnvironmentSQLServerConnection } from "../sqlserver_connection";
import { installSettings } from "../../test_helpers/settings_env";
import { type BrokerLimits, SessionBroker } from "./broker";
import { sessionBroker } from "./instance";
import { METADATA_LOCK_TIMEOUT_MS } from "./postgres_sessions";
import { type Lane, withSessionScope } from "./scope";
import {
   BrokeredSqlServerPool,
   contextInfo,
   isRefusedSqlServerLogin,
   laneRequestTimeoutMs,
   laneSettingsBatch,
   ownRequestTimeoutMs,
   retireSqlServerGroupKey,
   sqlserverDatabaseKey,
   sqlserverGroupKey,
   sqlserverGroupKeyCount,
   sqlserverSessionDriver,
   type SqlServerSession,
   type TdsConnection,
} from "./sqlserver_sessions";

/** A tedious connection that answers every batch at once, unless told to hang. */
class FakeTds extends EventEmitter implements TdsConnection {
   static made: FakeTds[] = [];
   config = { options: { requestTimeout: 600_000 as number | undefined } };
   closed = false;
   hasError = false;
   batches: string[] = [];
   resets = 0;
   cancels = 0;
   hangBatches = false;
   /** Hang the lane settings too, which hangBatches answers. */
   hangSettings = false;
   hangResets = false;
   current?: TdsRequest;

   /** tedious's own field: the request in flight. */
   get request(): TdsRequest | undefined {
      return this.current;
   }
   timeouts: (number | undefined)[] = [];

   constructor() {
      super();
      FakeTds.made.push(this);
   }

   execSqlBatch(request: TdsRequest): void {
      this.makeRequest(request);
   }

   execSql(request: TdsRequest): void {
      this.makeRequest(request);
   }

   makeRequest(request: TdsRequest): void {
      const r = request as unknown as {
         sqlTextOrProcedure: string;
         callback: (err?: Error, rowCount?: number, rows?: unknown[]) => void;
      };
      this.current = request;
      this.batches.push(r.sqlTextOrProcedure);
      this.timeouts.push(this.config.options.requestTimeout);
      if (
         (this.hangBatches &&
            !r.sqlTextOrProcedure.startsWith("SET CONTEXT_INFO")) ||
         this.hangSettings
      )
         return;
      setImmediate(() => {
         if (this.current === request) this.current = undefined;
         r.callback(undefined, 0, []);
      });
   }

   reset(callback: (err?: Error | null) => void): void {
      this.resets++;
      if (this.hangResets) return;
      setImmediate(() => callback(null));
   }

   cancel(): boolean {
      const request = this.current;
      if (!request) return false;
      this.cancels++;
      request.cancel();
      setImmediate(() => {
         this.current = undefined;
         (
            request as unknown as {
               callback: (err?: Error) => void;
            }
         ).callback(Object.assign(new Error("Canceled."), { code: "ECANCEL" }));
      });
      return true;
   }

   close(): void {
      if (this.closed) return;
      this.closed = true;
      this.emit("end");
   }
}

function limits(overrides: Partial<BrokerLimits> = {}): () => BrokerLimits {
   const l: BrokerLimits = {
      perDatabase: 5,
      total: 64,
      waitMs: 2_000,
      queueMax: 100,
      idleMs: 10_000,
      maxLifetimeMs: 0,
      loginsPerSecond: 1_000,
      loginBurst: 1_000,
      statementsPerDatabase: undefined,
      breaker: true,
      ...overrides,
   };
   return () => l;
}

const tick = (ms = 5) => new Promise((r) => setTimeout(r, ms));

function brokerWith(
   connect: (observe: (c: TdsConnection) => void) => Promise<TdsConnection>,
   overrides: Partial<BrokerLimits> = {},
   timings: {
      loginMs?: number;
      roundTripMs?: number;
      breakerCooldownMs?: number;
   } = {},
) {
   const broker = new SessionBroker(
      limits(overrides),
      "throw",
      undefined,
      timings,
   );
   const member = broker.register<SqlServerSession>({
      databaseKey: "sqlserver:fake:1433/db",
      groupKey: "g",
      connectionName: "mssql",
      reuse: true,
      driver: sqlserverSessionDriver({ connect, requestTimeoutMs: 600_000 }),
   });
   return { broker, member };
}

/** A statement through `member`: lent, run as one batch, given back. */
async function statement(
   member: ReturnType<typeof brokerWith>["member"],
   lane: Lane,
   sql = "SELECT 1",
): Promise<FakeTds> {
   const lease = await member.acquire(lane, "spec");
   const connection = lease.session.connection as FakeTds;
   connection.batches.push(sql);
   lease.release();
   return connection;
}

afterEach(() => {
   FakeTds.made = [];
});

describe("the database a SQL Server connection reaches", () => {
   it("is its server, port and database, or its instance in place of the port, folded to lower case", () => {
      expect(
         sqlserverDatabaseKey({
            server: "DB.Example.com",
            port: 1433,
            database: "Sales",
         }),
      ).toBe("sqlserver:db.example.com:1433/sales");
      expect(
         sqlserverDatabaseKey({
            server: "db.example.com",
            port: 1433,
            database: "Sales",
            options: { instanceName: "REPORTING" },
         }),
      ).toBe("sqlserver:db.example.com\\reporting/sales");
   });

   it("is read from the connector's config, `host,port` and `host\\instance` included", () => {
      const key = (config: object) =>
         sqlserverDatabaseKey(
            new BrokeredSqlServerPool({ connectionName: "c", config }).config,
         );
      expect(key({ server: "h,1500", database: "d", user: "u" })).toBe(
         "sqlserver:h:1500/d",
      );
      expect(key({ server: "h", instanceName: "i", database: "d" })).toBe(
         "sqlserver:h\\i/d",
      );
      expect(key({ server: "h\\i", database: "d" })).toBe("sqlserver:h\\i/d");
   });
});

describe("a SQL Server session group's key", () => {
   it("is one login's, and forgotten once its group retires", () => {
      const before = sqlserverGroupKeyCount();
      const a = sqlserverGroupKey({ server: "h", user: "u", password: "p1" });
      expect(
         sqlserverGroupKey({ server: "h", user: "u", password: "p1" }),
      ).toBe(a);
      const b = sqlserverGroupKey({ server: "h", user: "u", password: "p2" });
      expect(b).not.toBe(a);
      expect(sqlserverGroupKeyCount()).toBe(before + 2);
      retireSqlServerGroupKey(a);
      retireSqlServerGroupKey(b);
      expect(sqlserverGroupKeyCount()).toBe(before);
   });
});

describe("a SQL Server lane's settings", () => {
   it("name the lane and path in CONTEXT_INFO, and hold a catalog read's lock wait", () => {
      expect(laneSettingsBatch("query", "query")).toBe(
         `SET CONTEXT_INFO ${contextInfo("query", "query")};`,
      );
      expect(laneSettingsBatch("metadata", "collation")).toBe(
         `SET CONTEXT_INFO ${contextInfo("metadata", "collation")}; SET LOCK_TIMEOUT ${METADATA_LOCK_TIMEOUT_MS};`,
      );
      expect(
         Buffer.from(
            contextInfo("metadata", "a b'c").slice(2),
            "hex",
         ).toString(),
      ).toBe("malloy-publisher/metadata/a_b_c");
      expect(contextInfo("query", "x".repeat(400)).length).toBe(2 + 2 * 128);
   });

   it("time a request out at the lower of the lane's and the connection's own", () => {
      const query = settings.get("sessions.queryStatementTimeoutMs");
      const metadata = settings.get("sessions.metadataStatementTimeoutMs");
      expect(laneRequestTimeoutMs("query", 600_000)).toBe(
         Math.min(query, 600_000),
      );
      expect(laneRequestTimeoutMs("metadata", 600_000)).toBe(metadata);
      expect(laneRequestTimeoutMs("metadata", 1_000)).toBe(1_000);
      // A build's lane timeout (60 min) is above the connector's own.
      expect(laneRequestTimeoutMs("build", 600_000)).toBe(600_000);
      // A query's own timeout, from its request, replaces the lane's.
      expect(laneRequestTimeoutMs("query", 600_000, 5_000)).toBe(5_000);
      // Never past the longest timer the runtime keeps.
      expect(laneRequestTimeoutMs("query", 0, 3_000_000_000)).toBe(
         2_147_483_647,
      );
      expect(laneRequestTimeoutMs("metadata", 600_000, 5_000)).toBe(metadata);
   });

   it("are not held to the connector's 10 min default when the connection sets no request timeout", () => {
      // Unset, the connection's own is none: a query runs to the timeoutMs it
      // asked for, up to query.maxTimeoutMs, and a build to its 60 min.
      expect(ownRequestTimeoutMs({ server: "s" })).toBe(0);
      expect(
         ownRequestTimeoutMs({ server: "s", requestTimeoutMs: 1_234 }),
      ).toBe(1_234);
      expect(
         ownRequestTimeoutMs({
            connectionString: "Server=s;Database=d;Request Timeout=4321",
         }),
      ).toBe(4_321);
      expect(
         ownRequestTimeoutMs({
            connectionString: "Server=s;Database=d",
            requestTimeoutMs: 999,
         }),
      ).toBe(999);
      expect(
         ownRequestTimeoutMs({ connectionString: "Server=s;Database=d" }),
      ).toBe(0);
      expect(laneRequestTimeoutMs("query", 0, 20 * 60_000)).toBe(20 * 60_000);
      expect(laneRequestTimeoutMs("build", 0)).toBe(
         settings.get("sessions.buildStatementTimeoutMs"),
      );
   });
});

describe("a refused SQL Server login", () => {
   it("is one of the resource and connection-limit errors, by number or by message", () => {
      const numbered = Object.assign(new Error("Login failed."), {
         code: "ELOGIN",
         number: 10928,
      });
      expect(isRefusedSqlServerLogin(numbered)).toBe(true);
      expect(
         isRefusedSqlServerLogin(
            new Error(
               "Resource ID : 2. The session limit for the database is 300 and has been reached.",
            ),
         ),
      ).toBe(true);
      expect(
         isRefusedSqlServerLogin({
            message: "outer",
            originalError: new Error(
               "Could not connect because the maximum number of '8' user connections has already been reached.",
            ),
         }),
      ).toBe(true);
      expect(
         isRefusedSqlServerLogin(
            Object.assign(new Error("Login failed for user 'u'."), {
               code: "ELOGIN",
               number: 18456,
            }),
         ),
      ).toBe(false);
   });

   it("is a hang-up during the login only once the connection has logged in before", () => {
      const hangUp = Object.assign(
         new Error("Connection lost - socket hang up"),
         {
            code: "ESOCKET",
         },
      );
      expect(isRefusedSqlServerLogin(hangUp, false)).toBe(false);
      expect(isRefusedSqlServerLogin(hangUp, true)).toBe(true);
      const unreachable = Object.assign(
         new Error("Failed to connect to h:1433 - connect ECONNREFUSED"),
         { code: "ESOCKET" },
      );
      expect(isRefusedSqlServerLogin(unreachable, true)).toBe(false);
   });

   it("opens the breaker, with the number the server sent during the login", async () => {
      let refuse = false;
      const { broker, member } = brokerWith(
         async (observe) => {
            const c = new FakeTds();
            observe(c);
            if (refuse) {
               c.emit("errorMessage", { number: 10928 });
               throw Object.assign(new Error("Login failed."), {
                  code: "ELOGIN",
               });
            }
            return c;
         },
         { perDatabase: 3, waitMs: 200 },
         { breakerCooldownMs: 10_000 },
      );
      const held = await member.acquire("query", "spec");
      refuse = true;
      const err = await member.acquire("query", "spec").catch((e: Error) => e);
      expect((err as Error).name).toBe("ConnectionPoolExhaustedError");
      expect((err as { pool?: { cause?: string } }).pool?.cause).toBe(
         "breaker",
      );
      const [status] = broker.status();
      expect(status.breaker).toBe("open");
      expect(status.capEffective).toBe(1);
      held.release();
      await member.close();
   });

   it("is reported as it is when not a refusal, and spends its token", async () => {
      const { member } = brokerWith(async () => {
         throw Object.assign(new Error("Login failed for user 'u'."), {
            code: "ELOGIN",
         });
      });
      const err = await member.acquire("query", "spec").catch((e: Error) => e);
      expect((err as Error).message).toBe("Login failed for user 'u'.");
      await member.close();
   });
});

describe("a brokered SQL Server session", () => {
   it("is reused, reset between callers, and lent with its lane's settings", async () => {
      const { member } = brokerWith(async () => new FakeTds());
      const first = await statement(member, "query");
      await tick();
      const second = await statement(member, "metadata");
      await tick();
      expect(second).toBe(first);
      expect(FakeTds.made.length).toBe(1);
      expect(first.resets).toBe(2);
      expect(
         first.batches.filter((b) => b.startsWith("SET CONTEXT_INFO")),
      ).toEqual([
         laneSettingsBatch("query", "spec"),
         laneSettingsBatch("metadata", "spec"),
      ]);
      // The metadata lane's timeout, set as it was lent.
      expect(first.config.options.requestTimeout).toBe(
         laneRequestTimeoutMs("metadata", 600_000),
      );
      await member.close();
   });

   it("gives up on a login that never answers, and closes it if it answers late", async () => {
      let late: FakeTds | undefined;
      let answer: (() => void) | undefined;
      const { member } = brokerWith(
         () =>
            new Promise<TdsConnection>((resolve) => {
               answer = () => {
                  late = new FakeTds();
                  resolve(late);
               };
            }),
         { waitMs: 1_000 },
         { loginMs: 50 },
      );
      const err = await member.acquire("query", "spec").catch((e: Error) => e);
      expect((err as Error).name).toBe("SessionRoundTripTimeout");
      answer?.();
      await tick();
      expect(late?.closed).toBe(true);
      await member.close();
   });

   it("is destroyed when its reset never answers, and a caller gets another", async () => {
      const { broker, member } = brokerWith(
         async () => new FakeTds(),
         {},
         {
            roundTripMs: 50,
         },
      );
      const lease = await member.acquire("query", "spec");
      const first = lease.session.connection as FakeTds;
      first.hangResets = true;
      lease.release();
      await tick(100);
      expect(first.closed).toBe(true);
      const second = await statement(member, "query");
      expect(second).not.toBe(first);
      expect(broker.status()[0].open).toBe(1);
      await member.close();
   });

   it("is destroyed when its lane settings never answer, and the caller asks again", async () => {
      let n = 0;
      const { member } = brokerWith(
         async () => {
            const c = new FakeTds();
            if (++n === 1) {
               c.execSqlBatch = () => undefined; // the lend batch hangs
            }
            return c;
         },
         {},
         { roundTripMs: 50 },
      );
      const lease = await member.acquire("query", "spec");
      expect(FakeTds.made[0].closed).toBe(true);
      expect(lease.session.connection).toBe(FakeTds.made[1]);
      lease.release();
      await member.close();
   });

   it("cancels its statement on the server when its scope aborts, and is destroyed", async () => {
      const { member } = brokerWith(async () => new FakeTds());
      const controller = new AbortController();
      const lease = await withSessionScope({ signal: controller.signal }, () =>
         member.acquire("query", "spec"),
      );
      const connection = lease.session.connection as FakeTds;
      connection.hangBatches = true;
      // A statement in flight, as mssql sends it.
      const { Request } = createRequire(import.meta.url)("tedious") as {
         Request: new (sql: string, cb: (err?: Error) => void) => TdsRequest;
      };
      const ran = new Promise<Error | undefined>((resolve) =>
         connection.execSqlBatch(new Request("WAITFOR DELAY '00:01'", resolve)),
      );
      controller.abort();
      const err = await ran;
      expect((err as { code?: string }).code).toBe("ECANCEL");
      expect(connection.cancels).toBe(1);
      await tick();
      expect(lease.cancelled).toBe(true);
      expect(connection.closed).toBe(true);
      lease.release();
      await member.close();
   });
});

describe("a SQL Server statement's lane timeout", () => {
   it("is a wall-clock deadline: a statement still running at it fails ETIMEOUT, is cancelled, and its session destroyed", async () => {
      const { member } = brokerWith(async () => new FakeTds());
      const lease = await withSessionScope({ statementTimeoutMs: 50 }, () =>
         member.acquire("query", "spec"),
      );
      const connection = lease.session.connection as FakeTds;
      connection.hangBatches = true;
      const { Request } = createRequire(import.meta.url)("tedious") as {
         Request: new (sql: string, cb: (err?: Error) => void) => TdsRequest;
      };
      const started = Date.now();
      const err = await new Promise<Error | undefined>((resolve) =>
         connection.execSqlBatch(new Request("SELECT 1", resolve)),
      );
      expect(Date.now() - started).toBeLessThan(1_000);
      expect(connection.cancels).toBe(1);
      expect(lease.session.cancelled).toBe(true);
      // The fake answers the attention with an error of its own (ECANCEL),
      // as tedious does when the acknowledgement never comes ("Failed to
      // cancel request"): the caller still gets the deadline's ETIMEOUT, a
      // statement timeout, as Postgres's 57014 is, so a query answers 504.
      expect((err as { code?: string } | undefined)?.code).toBe("ETIMEOUT");
      expect(err?.message).toBe("Timeout: Request failed to complete in 50ms");
      expect(isDatabaseStatementTimeout(err)).toBe(true);
      const answered = await runWithQueryTimeout(async () => {
         throw new Error("Malloy query failed", { cause: err });
      }, 60_000).catch((e: Error) => e);
      expect(answered).toBeInstanceOf(QueryTimeoutError);
      expect(internalErrorToHttpError(answered, { log: false }).status).toBe(
         504,
      );
      lease.release(lease.session.cancelled);
      await tick();
      expect(connection.closed).toBe(true);
      await member.close();
   });

   it("ends with the session's return: a reset session carries no deadline", async () => {
      const { member } = brokerWith(async () => new FakeTds());
      const lease = await withSessionScope({ statementTimeoutMs: 30 }, () =>
         member.acquire("query", "spec"),
      );
      const session = lease.session;
      expect(session.deadline).toBeDefined();
      lease.release();
      await tick();
      expect(session.deadline).toBeUndefined();
      await tick(60);
      expect(session.cancelled).toBe(false);
      await member.close();
   });
});

describe("a SQL Server login that Azure SQL could not serve", () => {
   it("keeps tedious's own login retries", () => {
      const pool = new BrokeredSqlServerPool({
         connectionName: "retries",
         config: { server: "h", database: "d" },
      });
      const options = pool.config.options as Record<string, unknown>;
      expect(options.maxRetriesOnTransientErrors).toBeUndefined();
      expect(options.appName).toBe("malloy-publisher");
   });

   for (const [number, kind] of [
      [40613, "unreachable"],
      [40197, "unreachable"],
      [40501, "unreachable"],
      [10928, "busy"],
      [10936, "busy"],
   ] as const) {
      it(`is never read as rejected credentials (${number})`, async () => {
         let observed: FakeTds | undefined;
         const driver = sqlserverSessionDriver({
            requestTimeoutMs: 0,
            connect: async (observe) => {
               observed = new FakeTds();
               observe(observed);
               observed.emit("errorMessage", { number });
               throw Object.assign(new Error("Login failed."), {
                  code: "ELOGIN",
               });
            },
         });
         const err = await driver.open().catch((e: unknown) => e);
         expect(isCredentialRejection(err)).toBe(false);
         expect(classifyDriverError(err)).toBe(kind);
         // The login's listener is gone once the login settles.
         expect(observed?.listenerCount("errorMessage")).toBe(0);
      });
   }

   it("reads only its last attempt's number: 40613, then a retry, then 18456 is a password", async () => {
      let observed: FakeTds | undefined;
      const driver = sqlserverSessionDriver({
         requestTimeoutMs: 0,
         connect: async (observe) => {
            observed = new FakeTds();
            observe(observed);
            observed.emit("errorMessage", { number: 40613 });
            observed.emit("retry");
            observed.emit("errorMessage", { number: 18456 });
            throw Object.assign(new Error("Login failed for user 'u'."), {
               code: "ELOGIN",
            });
         },
      });
      const err = await driver.open().catch((e: unknown) => e);
      expect(classifyDriverError(err)).toBe("auth");
      expect(observed?.listenerCount("retry")).toBe(0);
   });

   it("still reads a wrong password as rejected credentials", async () => {
      const driver = sqlserverSessionDriver({
         requestTimeoutMs: 0,
         connect: async (observe) => {
            const c = new FakeTds();
            observe(c);
            c.emit("errorMessage", { number: 18456 });
            throw Object.assign(new Error("Login failed for user 'u'."), {
               code: "ELOGIN",
            });
         },
      });
      const err = await driver.open().catch((e: unknown) => e);
      expect(classifyDriverError(err)).toBe("auth");
   });

   it("removes its error listener after a login that succeeds", async () => {
      let observed: FakeTds | undefined;
      const driver = sqlserverSessionDriver({
         requestTimeoutMs: 0,
         connect: async (observe) => {
            observed = new FakeTds();
            observe(observed);
            return observed;
         },
      });
      const session = await driver.open();
      expect(observed?.listenerCount("errorMessage")).toBe(0);
      driver.close(session);
   });
});

describe("a SQL Server error that is not a statement timeout", () => {
   it("is never read as one (no 504): a connect timeout, the login deadline, a lock wait (1222)", async () => {
      const mssql = createRequire(import.meta.url)("mssql") as {
         ConnectionError: new (e: Error) => Error;
         RequestError: new (e: Error) => Error;
      };
      const tedious = createRequire(import.meta.url)("tedious") as {
         ConnectionError: new (m: string, c: string) => Error;
         RequestError: new (m: string, c: string) => Error;
      };
      // tedious's connect timeout, as mssql wraps it.
      const connectTimeout = new mssql.ConnectionError(
         new tedious.ConnectionError(
            "Failed to connect to db.example:1433 in 15000ms",
            "ETIMEOUT",
         ),
      );
      // The broker driver's own login deadline.
      const loginDeadline = Object.assign(
         new Error("The SQL Server login did not finish within 30 s"),
         { name: "ConnectionError", code: "ETIMEOUT" },
      );
      // SQL Server's own lock wait (SET LOCK_TIMEOUT on the catalog lane).
      const lockWait = new mssql.RequestError(
         Object.assign(
            new tedious.RequestError(
               "Lock request time out period exceeded.",
               "EREQUEST",
            ),
            { number: 1222 },
         ),
      );
      for (const error of [connectTimeout, loginDeadline, lockWait]) {
         expect(isDatabaseStatementTimeout(error)).toBe(false);
         const wrapped = new Error("Malloy query failed", { cause: error });
         const answered = await runWithQueryTimeout(async () => {
            throw wrapped;
         }, 60_000).catch((e: Error) => e);
         expect(answered).not.toBeInstanceOf(QueryTimeoutError);
      }
   });
});

describe("a SQL Server login that does not finish", () => {
   it("is closed at its deadline, its retries with it, and reported as a connect timeout", async () => {
      let observed: FakeTds | undefined;
      const driver = sqlserverSessionDriver({
         requestTimeoutMs: 0,
         loginDeadlineMs: 50,
         connect: (observe) =>
            new Promise<TdsConnection>((_, reject) => {
               observed = new FakeTds();
               observe(observed);
               // tedious retrying a transient refusal: it ends only when closed.
               observed.once("end", () =>
                  reject(
                     Object.assign(new Error("Connection closed"), {
                        code: "ECLOSE",
                     }),
                  ),
               );
            }),
      });
      const started = Date.now();
      const err = (await driver.open().catch((e: unknown) => e)) as Error & {
         code?: string;
      };
      expect(Date.now() - started).toBeLessThan(1_000);
      expect(err.code).toBe("ETIMEOUT");
      expect(classifyDriverError(err)).toBe("unreachable");
      // A login that did not finish is no statement timeout: never a 504.
      expect(isDatabaseStatementTimeout(err)).toBe(false);
      // Closed before the broker could free its slot.
      expect(observed?.closed).toBe(true);
   });

   it("closes a login that answers after its deadline", async () => {
      let answer: (() => void) | undefined;
      const late = new FakeTds();
      const driver = sqlserverSessionDriver({
         requestTimeoutMs: 0,
         loginDeadlineMs: 30,
         connect: () =>
            new Promise<TdsConnection>((resolve) => {
               answer = () => resolve(late);
            }),
      });
      await driver.open().catch(() => undefined);
      answer?.();
      await tick();
      expect(late.closed).toBe(true);
   });
});

describe("pooler on a SQL Server connection", () => {
   it("is ignored: sessions are still reused and lent with their lane settings", async () => {
      const original = BrokeredSqlServerPool.prototype as unknown as {
         _poolCreate: () => Promise<TdsConnection>;
      };
      const saved = original._poolCreate;
      original._poolCreate = async () => new FakeTds();
      const connection = new EnvironmentSQLServerConnection(
         "mssql_pooler",
         { server: "pooler.example.com", database: "d" },
         { pooler: "transaction" },
      );
      try {
         await connection.runRawSQL("SELECT 1");
         await tick();
         await connection.runRawSQL("SELECT 1");
         await tick();
         expect(FakeTds.made.length).toBe(1);
         expect(FakeTds.made[0].batches[0]).toBe(
            laneSettingsBatch("query", "query"),
         );
      } finally {
         await connection.close();
         original._poolCreate = saved;
      }
   });
});

describe("a SQL Server connection with setupSQL", () => {
   it("sends its lane's settings again after the setup, ahead of every batch", async () => {
      const original = BrokeredSqlServerPool.prototype as unknown as {
         _poolCreate: () => Promise<TdsConnection>;
      };
      const saved = original._poolCreate;
      original._poolCreate = async () => new FakeTds();
      const connection = new EnvironmentSQLServerConnection("mssql_setup", {
         server: "setup.example.com",
         database: "d",
         setupSQL: "SET LOCK_TIMEOUT 1",
      });
      try {
         await withSessionScope({ lane: "metadata", path: "spec" }, () =>
            connection.runRawSQL("SELECT 1"),
         );
         const batch = FakeTds.made[0].batches.find((b) =>
            b.includes("SELECT 1"),
         )!;
         const setup = batch.indexOf("SET LOCK_TIMEOUT 1;");
         const lane = batch.indexOf(
            `SET LOCK_TIMEOUT ${METADATA_LOCK_TIMEOUT_MS}`,
         );
         expect(setup).toBeGreaterThanOrEqual(0);
         expect(lane).toBeGreaterThan(setup);
      } finally {
         await connection.close();
         original._poolCreate = saved;
      }
   });
});

describe("Malloy's SQL Server connection over the broker", () => {
   // The connector reaches the pool through a private field; this fails if
   // it stops reading it, which would leave SQL Server outside the broker.
   it("sends every batch through the broker's session, which goes back reset", async () => {
      const original = BrokeredSqlServerPool.prototype as unknown as {
         _poolCreate: () => Promise<TdsConnection>;
      };
      const saved = original._poolCreate;
      original._poolCreate = async () => new FakeTds();
      const connection = new EnvironmentSQLServerConnection("mssql_spec", {
         server: "seam.example.com",
         database: "seam",
         user: "u",
         password: "p",
      });
      try {
         await connection.runRawSQL("SELECT 1 AS one");
         await withSessionScope({ lane: "query", path: "test" }, () =>
            connection.test(),
         );
         await tick();
         expect(FakeTds.made.length).toBe(1);
         const fake = FakeTds.made[0];
         const sent = fake.batches;
         expect(sent[0]).toBe(laneSettingsBatch("query", "query"));
         expect(sent[1]).toContain("SELECT 1 AS one");
         expect(sent[2]).toBe(laneSettingsBatch("query", "test"));
         expect(fake.resets).toBe(2);
         const status = sessionBroker()
            .status()
            .find((d) =>
               d.connections.some((c) => c.connection === "mssql_spec"),
            );
         expect(status).toMatchObject({ open: 1, inUse: 0 });
         // Malloy's own cancel (a stream it stops reading) destroys it.
         fake.hangBatches = true;
         const controller = new AbortController();
         const stream = connection.runSQLStream("SELECT 2", {
            abortSignal: controller.signal,
         });
         const next = stream.next().catch((e: Error) => e);
         // Aborted once the statement is on the wire, not while it waits.
         for (
            let i = 0;
            i < 200 && !fake.batches.some((b) => b.includes("SELECT 2"));
            i++
         ) {
            await tick(1);
         }
         controller.abort();
         await next;
         await tick();
         expect(fake.cancels).toBe(1);
         expect(fake.closed).toBe(true);
      } finally {
         await connection.close();
         original._poolCreate = saved;
      }
      expect(
         sessionBroker()
            .status()
            .some((d) =>
               d.connections.some((c) => c.connection === "mssql_spec"),
            ),
      ).toBe(false);
      // Closed for good: a statement after it is refused, and joins nothing.
      const err = await connection.runRawSQL("SELECT 3").catch((e: Error) => e);
      expect((err as Error).message).toContain("is closed");
      expect(
         sessionBroker()
            .status()
            .some((d) =>
               d.connections.some((c) => c.connection === "mssql_spec"),
            ),
      ).toBe(false);
   });

   it("is on its database from load, named by its environment, before any statement", async () => {
      const original = BrokeredSqlServerPool.prototype as unknown as {
         _poolCreate: () => Promise<TdsConnection>;
      };
      const saved = original._poolCreate;
      original._poolCreate = async () => new FakeTds();
      const made = FakeTds.made.length;
      const live = buildEnvironmentMalloyConfig(
         [
            {
               name: "mssql_declared",
               type: "sqlserver",
               sessionLimit: 2,
               sqlserverConnection: {
                  server: "declared.example.com",
                  database: "d",
                  user: "u",
                  password: "p",
               },
            } as never,
         ],
         "/tmp",
         false,
         { environmentName: "env_declared" },
      );
      try {
         const entry = sessionBroker()
            .status()
            .find((d) =>
               d.connections.some((c) => c.connection === "mssql_declared"),
            );
         expect(entry).toMatchObject({
            connections: [
               { environment: "env_declared", connection: "mssql_declared" },
            ],
            open: 0,
            cap: 2,
         });
         // No login until a statement asks for one.
         expect(FakeTds.made.length).toBe(made);
         // The lookup answers the connection built at load.
         const connection =
            (await live.malloyConfig.connections.lookupConnection(
               "mssql_declared",
            )) as EnvironmentSQLServerConnection;
         await connection.runRawSQL("SELECT 1");
         expect(FakeTds.made.length).toBe(made + 1);
      } finally {
         await live.releaseConnections();
         original._poolCreate = saved;
      }
      expect(
         sessionBroker()
            .status()
            .some((d) =>
               d.connections.some((c) => c.connection === "mssql_declared"),
            ),
      ).toBe(false);
   });

   it("closes a connection test's session whose lane settings never answer, and frees its slot", async () => {
      const made: FakeTds[] = [];
      const pool = new BrokeredSqlServerPool({
         connectionName: "mssql_probe_hang",
         config: { server: "probehang.example.com", database: "d" },
         probe: true,
         probeSettingsMs: 50,
         connect: async () => {
            const fake = new FakeTds();
            fake.hangSettings = made.length === 0;
            made.push(fake);
            return fake;
         },
      });
      const acquire = (
         pool as unknown as {
            acquire: (r: unknown) => Promise<TdsConnection>;
         }
      ).acquire.bind(pool);
      try {
         const err = await withSessionScope(
            { lane: "query", path: "test" },
            () => acquire(undefined),
         ).catch((e: Error) => e);
         expect((err as Error).message).toContain(
            "did not answer within 50 ms",
         );
         await tick();
         expect(made[0].closed).toBe(true);
         // The slot is free: the next test logs in and is lent its settings.
         const lent = await withSessionScope(
            { lane: "query", path: "test" },
            () => acquire(undefined),
         );
         expect(made[1].batches[0]).toBe(laneSettingsBatch("query", "test"));
         pool.release(lent);
      } finally {
         await pool.retire();
      }
   });

   it("closes for good only once a drain already under way has its lease back", async () => {
      const pool = new BrokeredSqlServerPool({
         connectionName: "mssql_drain_close",
         config: { server: "drainclose.example.com", database: "d" },
         connect: async () => new FakeTds(),
      });
      const acquire = (
         pool as unknown as {
            acquire: (r: unknown) => Promise<TdsConnection>;
         }
      ).acquire.bind(pool);
      const lent = await acquire(undefined);
      let drained = false;
      let closed = false;
      const draining = pool.end().then(() => (drained = true));
      const closing = pool.retire().then(() => (closed = true));
      await tick(20);
      // The lease is still out: neither the drain nor the close is done.
      expect(drained).toBe(false);
      expect(closed).toBe(false);
      pool.release(lent);
      await Promise.all([draining, closing]);
      expect(closed).toBe(true);
   });

   it("shares sessions only with a connection that sets the same request timeout", async () => {
      const original = BrokeredSqlServerPool.prototype as unknown as {
         _poolCreate: () => Promise<TdsConnection>;
      };
      const saved = original._poolCreate;
      original._poolCreate = async () => new FakeTds();
      const base = { server: "timeouts.example.com", database: "d" };
      // The driver reads both as 10 min; Publisher reads the first as none.
      const unset = new EnvironmentSQLServerConnection("mssql_t_unset", base);
      const tenMinutes = new EnvironmentSQLServerConnection("mssql_t_set", {
         ...base,
         requestTimeoutMs: 600_000,
      });
      const made = FakeTds.made.length;
      try {
         await unset.runRawSQL("SELECT 1");
         await tick();
         await tenMinutes.runRawSQL("SELECT 1");
         await tick();
         // Two groups, so the second is not lent the first's idle session.
         expect(FakeTds.made.length).toBe(made + 2);
         const status = sessionBroker()
            .status()
            .find((d) =>
               d.connections.some((c) => c.connection === "mssql_t_set"),
            );
         // One database, one cap.
         expect(status?.connections.map((c) => c.connection).sort()).toEqual([
            "mssql_t_set",
            "mssql_t_unset",
         ]);
      } finally {
         await unset.close();
         await tenMinutes.close();
         original._poolCreate = saved;
      }
   });

   it("joins the broker again after a drain, which is not a close", async () => {
      const original = BrokeredSqlServerPool.prototype as unknown as {
         _poolCreate: () => Promise<TdsConnection>;
      };
      const saved = original._poolCreate;
      original._poolCreate = async () => new FakeTds();
      const connection = new EnvironmentSQLServerConnection("mssql_drain", {
         server: "drain.example.com",
         database: "d",
      });
      try {
         await connection.runRawSQL("SELECT 1");
         await connection.drain();
         await connection.runRawSQL("SELECT 1");
      } finally {
         await connection.close();
         original._poolCreate = saved;
      }
   });

   it("shares its sessions with an identical connection after a drain and a rejoin", async () => {
      const original = BrokeredSqlServerPool.prototype as unknown as {
         _poolCreate: () => Promise<TdsConnection>;
      };
      const saved = original._poolCreate;
      original._poolCreate = async () => new FakeTds();
      const config = { server: "rejoin.example.com", database: "d", user: "u" };
      const first = new EnvironmentSQLServerConnection(
         "mssql_rejoin_a",
         config,
      );
      const second = new EnvironmentSQLServerConnection(
         "mssql_rejoin_b",
         config,
      );
      try {
         await first.runRawSQL("SELECT 1");
         await first.drain();
         await tick();
         // Rejoined after its group retired, then an identical connection.
         await first.runRawSQL("SELECT 1");
         await tick();
         await second.runRawSQL("SELECT 1");
         await tick();
         // One login before the drain, one after, shared by both.
         expect(FakeTds.made.length).toBe(2);
      } finally {
         await first.close();
         await second.close();
         original._poolCreate = saved;
      }
   });

   it("logs a connection test in fresh, though the live connection holds an idle session", async () => {
      const original = BrokeredSqlServerPool.prototype as unknown as {
         _poolCreate: () => Promise<TdsConnection>;
      };
      const saved = original._poolCreate;
      original._poolCreate = async () => new FakeTds();
      const sqlserverConnection = {
         server: "probe.example.com",
         database: "d",
         user: "u",
         password: "p",
      };
      const live = buildEnvironmentMalloyConfig(
         [
            {
               name: "mssql_live_probe",
               type: "sqlserver",
               sqlserverConnection,
            } as never,
         ],
         "/tmp",
      );
      try {
         const connection =
            (await live.malloyConfig.connections.lookupConnection(
               "mssql_live_probe",
            )) as EnvironmentSQLServerConnection;
         await connection.runRawSQL("SELECT 1");
         await tick();
         expect(FakeTds.made.length).toBe(1);
         const result = await testConnectionConfig({
            name: "mssql_probe_fresh",
            type: "sqlserver",
            sqlserverConnection,
         } as never);
         expect(result.status).toBe("ok");
         await tick();
         // A login of its own, closed after the test; the live idle session
         // was not lent to it and is still open.
         expect(FakeTds.made.length).toBe(2);
         expect(FakeTds.made[1].closed).toBe(true);
         expect(FakeTds.made[0].closed).toBe(false);
         // Never reused, so the broker lends it no settings: its pool gives
         // it the query lane's, with the catalog-read timeout as the scope
         // passes it, so the query lane's own never cuts it short.
         expect(FakeTds.made[1].batches[0]).toBe(
            laneSettingsBatch("query", "test"),
         );
         expect(FakeTds.made[1].timeouts[0]).toBe(
            laneRequestTimeoutMs(
               "query",
               0,
               settings.get("sessions.metadataStatementTimeoutMs"),
            ),
         );
      } finally {
         await live.releaseConnections();
         original._poolCreate = saved;
      }
   });

   it("cancels a connection test whose server stops answering at the catalog-read deadline", async () => {
      const original = BrokeredSqlServerPool.prototype as unknown as {
         _poolCreate: () => Promise<TdsConnection>;
      };
      const saved = original._poolCreate;
      const hung = new FakeTds();
      hung.hangBatches = true;
      original._poolCreate = async () => hung;
      const { restore } = installSettings({
         env: { PUBLISHER_SESSIONS_METADATA_STATEMENT_TIMEOUT_MS: "100" },
      });
      try {
         const result = await testConnectionConfig({
            name: "mssql_hung_probe",
            type: "sqlserver",
            sqlserverConnection: {
               server: "hung.example.com",
               database: "d",
               user: "u",
               password: "p",
            },
         } as never);
         expect(result.status).toBe("failed");
         expect(result.errorMessage).toContain("did not answer within 0.1 s");
         await tick(50);
         expect(hung.cancels).toBe(1);
         expect(hung.closed).toBe(true);
      } finally {
         restore();
         original._poolCreate = saved;
      }
   });

   describe("a connection test that cannot get a session", () => {
      const sqlserverConnection = {
         server: "busy.example.com",
         database: "d",
         user: "u",
         password: "p",
      };
      const original = BrokeredSqlServerPool.prototype as unknown as {
         _poolCreate: () => Promise<TdsConnection>;
      };
      const saved = original._poolCreate;
      afterEach(() => {
         original._poolCreate = saved;
      });

      it("answers failed with reason CONNECTION_POOL_EXHAUSTED when the database has no free session", async () => {
         const held = new FakeTds();
         held.hangBatches = true;
         original._poolCreate = async () => held;
         const { restore } = installSettings({
            env: {
               PUBLISHER_SESSIONS_PER_DATABASE: "1",
               PUBLISHER_SESSIONS_WAIT_MS: "100",
            },
         });
         const live = buildEnvironmentMalloyConfig(
            [
               {
                  name: "mssql_busy_live",
                  type: "sqlserver",
                  sqlserverConnection,
               } as never,
            ],
            "/tmp",
         );
         const stop = new AbortController();
         try {
            const connection =
               (await live.malloyConfig.connections.lookupConnection(
                  "mssql_busy_live",
               )) as EnvironmentSQLServerConnection;
            // The database's one session, held by a statement that never answers.
            const running = withSessionScope({ signal: stop.signal }, () =>
               connection.runRawSQL("SELECT 1"),
            ).catch((e: Error) => e);
            await tick(50);
            const result = await testConnectionConfig({
               name: "mssql_busy_probe",
               type: "sqlserver",
               sqlserverConnection,
            } as never);
            expect(result.status).toBe("failed");
            expect(result.reason).toBe("CONNECTION_POOL_EXHAUSTED");
            expect(result.errorMessage).toContain(
               "has no free database session",
            );
            stop.abort();
            await running;
         } finally {
            stop.abort();
            await live.releaseConnections();
            restore();
         }
      });

      it("answers the same reason when the deadline passes while it still waits for a session", async () => {
         const held = new FakeTds();
         held.hangBatches = true;
         original._poolCreate = async () => held;
         // The wait outlasts the deadline, so the deadline answers first.
         const { restore } = installSettings({
            env: {
               PUBLISHER_SESSIONS_PER_DATABASE: "1",
               PUBLISHER_SESSIONS_WAIT_MS: "5000",
               PUBLISHER_SESSIONS_METADATA_STATEMENT_TIMEOUT_MS: "100",
            },
         });
         const live = buildEnvironmentMalloyConfig(
            [
               {
                  name: "mssql_deadline_live",
                  type: "sqlserver",
                  sqlserverConnection,
               } as never,
            ],
            "/tmp",
         );
         const stop = new AbortController();
         try {
            const connection =
               (await live.malloyConfig.connections.lookupConnection(
                  "mssql_deadline_live",
               )) as EnvironmentSQLServerConnection;
            const running = withSessionScope({ signal: stop.signal }, () =>
               connection.runRawSQL("SELECT 1"),
            ).catch((e: Error) => e);
            await tick(50);
            const started = performance.now();
            const result = await testConnectionConfig({
               name: "mssql_deadline_probe",
               type: "sqlserver",
               sqlserverConnection,
            } as never);
            expect(result.status).toBe("failed");
            expect(result.reason).toBe("CONNECTION_POOL_EXHAUSTED");
            expect(result.errorMessage).toContain(
               "Connection 'mssql_deadline_probe' has no free database session",
            );
            // The deadline's own answer, well before the broker's 5 s wait.
            expect(result.errorMessage).toContain("within 0.1 s");
            expect(performance.now() - started).toBeLessThan(2_000);
            stop.abort();
            await running;
         } finally {
            stop.abort();
            await live.releaseConnections();
            restore();
         }
      });

      it("is not cut short by a lower query-lane statement timeout", async () => {
         const fake = new FakeTds();
         original._poolCreate = async () => fake;
         const { restore } = installSettings({
            env: { PUBLISHER_SESSIONS_QUERY_STATEMENT_TIMEOUT_MS: "5000" },
         });
         try {
            const result = await testConnectionConfig({
               name: "mssql_low_query_timeout",
               type: "sqlserver",
               sqlserverConnection,
            } as never);
            expect(result.status).toBe("ok");
            expect(fake.timeouts[0]).toBe(
               settings.get("sessions.metadataStatementTimeoutMs"),
            );
         } finally {
            restore();
         }
      });

      it("carries no reason when the database refuses the credentials", async () => {
         original._poolCreate = async () => {
            throw new Error("Login failed for user 'u'.");
         };
         const result = await testConnectionConfig({
            name: "mssql_bad_credentials",
            type: "sqlserver",
            sqlserverConnection,
         } as never);
         expect(result.status).toBe("failed");
         expect(result.errorMessage).toContain("Login failed");
         expect(result.reason).toBeUndefined();
      });
   });

   it("uses the one mssql the connector does, so its types are the pool's", () => {
      const fromServer = createRequire(import.meta.url).resolve("mssql");
      const connector = createRequire(
         createRequire(import.meta.url).resolve("@malloydata/db-sqlserver"),
      ).resolve("mssql");
      expect(fromServer).toBe(connector);
   });
});

/**
 * A real SQL Server: `sqlserver://user:password@host:port`, a login that may
 * read `sys.dm_exec_sessions` (VIEW SERVER STATE). Opt-in: the
 * `SQL Server sessions` job of connection-integration-tests.yml runs it
 * against a SQL Server 2022 service, and locally it runs where the variable
 * is set:
 *
 *   docker run -d --platform linux/amd64 -e ACCEPT_EULA=Y \
 *     -e 'MSSQL_SA_PASSWORD=Publisher_Sessions1!' -p 127.0.0.1:55833:1433 \
 *     mcr.microsoft.com/mssql/server:2022-latest
 *   export PUBLISHER_TEST_SQLSERVER_URL='sqlserver://sa:Publisher_Sessions1!@127.0.0.1:55833'
 *   bun test ./src/service/sessions/sqlserver_sessions.spec.ts
 */
const sqlserverUrl = process.env.PUBLISHER_TEST_SQLSERVER_URL;

function realConnection(name: string): EnvironmentSQLServerConnection {
   const url = new URL(sqlserverUrl!);
   return new EnvironmentSQLServerConnection(name, {
      server: url.hostname,
      port: Number(url.port || 1433),
      user: decodeURIComponent(url.username),
      password: decodeURIComponent(url.password),
      database: "master",
      trustServerCertificate: true,
   });
}

describe.skipIf(!sqlserverUrl)(
   "a brokered session on a real SQL Server",
   () => {
      it("is reused, reset between callers, and lent with its lane's settings", async () => {
         const connection = realConnection("mssql_real_reset");
         const pool = connection.brokeredPool();
         let lent: TdsConnection | undefined;
         try {
            // A caller leaves a temporary table, an open transaction and
            // session settings behind: one batch, as mssql's `batch()` sends it
            // (`query()` runs through sp_executesql, which refuses to leave a
            // transaction open).
            lent = await (
               pool as unknown as {
                  acquire: (r: unknown) => Promise<TdsConnection>;
               }
            ).acquire(undefined);
            const held = lent;
            const { Request } = createRequire(import.meta.url)("tedious") as {
               Request: new (
                  sql: string,
                  cb: (err?: Error) => void,
               ) => TdsRequest;
            };
            const spid = await new Promise<number>((resolve, reject) => {
               let value: unknown;
               const request = new Request(
                  "CREATE TABLE #left_behind (a int); BEGIN TRAN; INSERT #left_behind VALUES (1); SET LOCK_TIMEOUT 1234; SET CONTEXT_INFO 0x01; SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; SELECT @@SPID AS spid",
                  (err) => (err ? reject(err) : resolve(Number(value))),
               );
               request.on("row", (columns: { value: unknown }[]) => {
                  value = columns[0].value;
               });
               held.execSqlBatch(request);
            });
            pool.release(held);
            const first = { spid };
            const [next] = (
               await withSessionScope({ lane: "metadata", path: "spec" }, () =>
                  connection.runRawSQL(
                     `SELECT @@SPID AS spid, @@TRANCOUNT AS trancount,
                     OBJECT_ID('tempdb..#left_behind') AS left_behind,
                     @@LOCK_TIMEOUT AS lock_timeout,
                     CAST(CONTEXT_INFO() AS varchar(128)) AS context,
                     s.transaction_isolation_level AS isolation,
                     s.program_name AS program
                   FROM sys.dm_exec_sessions s WHERE s.session_id = @@SPID`,
                  ),
               )
            ).rows as Record<string, unknown>[];
            expect(next.spid).toBe(first.spid);
            expect(next.trancount).toBe(0);
            expect(next.left_behind).toBeNull();
            expect(next.lock_timeout).toBe(METADATA_LOCK_TIMEOUT_MS);
            expect(String(next.context).replace(/\0+$/, "")).toBe(
               "malloy-publisher/metadata/spec",
            );
            expect(next.isolation).toBe(2); // READ COMMITTED
            expect(next.program).toBe("malloy-publisher");
            // A query lane's session holds no lock timeout.
            const [query] = (
               await connection.runRawSQL(
                  "SELECT @@LOCK_TIMEOUT AS lock_timeout",
               )
            ).rows as { lock_timeout: number }[];
            expect(query.lock_timeout).toBe(-1);
         } finally {
            await connection.close();
         }
      });

      it("cancels a statement on the server when its scope aborts, and closes the session", async () => {
         const connection = realConnection("mssql_real_cancel");
         const watcher = realConnection("mssql_real_cancel_watch");
         try {
            // The physical connection, which a session id outlives.
            const [{ id }] = (
               await connection.runRawSQL(
                  "SELECT CAST(connection_id AS varchar(36)) AS id FROM sys.dm_exec_connections WHERE session_id = @@SPID",
               )
            ).rows as { id: string }[];
            const controller = new AbortController();
            const started = Date.now();
            const waiting = withSessionScope(
               { signal: controller.signal },
               () => connection.runRawSQL("WAITFOR DELAY '00:00:30'"),
            ).catch((err: Error) => err);
            // Aborted only once the WAITFOR runs on that connection.
            let running = false;
            for (let i = 0; i < 100 && !running; i++) {
               const [seen] = (
                  await watcher.runRawSQL(
                     `SELECT COUNT(*) AS n FROM sys.dm_exec_requests r JOIN sys.dm_exec_connections c ON c.session_id = r.session_id WHERE CAST(c.connection_id AS varchar(36)) = '${id}' AND r.wait_type = 'WAITFOR'`,
                  )
               ).rows as { n: number }[];
               running = seen.n > 0;
               if (!running) await tick(100);
            }
            expect(running).toBe(true);
            controller.abort();
            const err = await waiting;
            expect(err).toBeInstanceOf(Error);
            expect(Date.now() - started).toBeLessThan(15_000);
            // The cancelled session was closed, not handed on: its
            // connection is gone from the server.
            let gone = false;
            for (let i = 0; i < 50 && !gone; i++) {
               const [after] = (
                  await watcher.runRawSQL(
                     `SELECT COUNT(*) AS n FROM sys.dm_exec_connections WHERE CAST(connection_id AS varchar(36)) = '${id}'`,
                  )
               ).rows as { n: number }[];
               gone = after.n === 0;
               if (!gone) await tick(100);
            }
            expect(gone).toBe(true);
         } finally {
            await connection.close();
            await watcher.close();
         }
      });

      it("ends a statement past its lane's timeout on the server, and closes the session", async () => {
         const connection = realConnection("mssql_real_timeout");
         const pool = connection.brokeredPool();
         let lent: TdsConnection | undefined;
         try {
            // A session lent to the metadata lane times its requests out at
            // the lane's; shortened here on the lent connection itself.
            lent = await (
               pool as unknown as {
                  acquire: (r: unknown) => Promise<TdsConnection>;
               }
            ).acquire(undefined);
            const lease = lent;
            lease.config.options.requestTimeout = 300;
            const { Request } = createRequire(import.meta.url)("tedious") as {
               Request: new (
                  sql: string,
                  cb: (err?: Error) => void,
               ) => TdsRequest;
            };
            const started = Date.now();
            const err = await new Promise<Error | undefined>((resolve) =>
               lease.execSqlBatch(
                  new Request("WAITFOR DELAY '00:00:30'", resolve),
               ),
            );
            expect((err as { code?: string }).code).toBe("ETIMEOUT");
            // tedious's own timeout: a statement timeout, answered 504.
            expect(isDatabaseStatementTimeout(err)).toBe(true);
            expect(Date.now() - started).toBeLessThan(5_000);
            pool.release(lease);
            await tick(100);
            expect(lease.closed).toBe(true);
         } finally {
            // Back to the broker even when an assertion failed, or the close
            // below waits on it until the job times out. A second release is
            // a no-op.
            if (lent) pool.release(lent);
            await connection.close();
         }
      });
      it("cuts a streaming statement at its lane's deadline, on the server, and closes the session", async () => {
         const connection = realConnection("mssql_real_deadline_stream");
         const watcher = realConnection("mssql_real_deadline_watch");
         try {
            const started = Date.now();
            let rows = 0;
            const err = await withSessionScope(
               { statementTimeoutMs: 2_000 },
               async () => {
                  for await (const _ of connection.runSQLStream(
                     "SELECT a.object_id FROM sys.all_objects a CROSS JOIN sys.all_objects b CROSS JOIN sys.all_objects c",
                  )) {
                     rows++;
                  }
               },
            ).catch((e: Error) => e);
            expect(err).toBeInstanceOf(Error);
            expect(rows).toBeGreaterThan(0);
            expect(Date.now() - started).toBeLessThan(8_000);
            await tick(300);
            const [left] = (
               await watcher.runRawSQL(
                  "SELECT COUNT(*) AS n FROM sys.dm_exec_requests r JOIN sys.dm_exec_sessions s ON s.session_id = r.session_id WHERE s.program_name = 'malloy-publisher' AND r.session_id <> @@SPID",
               )
            ).rows as { n: number }[];
            expect(left.n).toBe(0);
         } finally {
            await connection.close();
            await watcher.close();
         }
      });

      it("cuts a paused stream at its lane's deadline and gives its session back", async () => {
         const connection = realConnection("mssql_real_deadline_paused");
         try {
            const rest = await withSessionScope(
               { statementTimeoutMs: 2_000 },
               async () => {
                  const iterator = connection.runSQLStream(
                     "SELECT a.object_id FROM sys.all_objects a CROSS JOIN sys.all_objects b",
                  );
                  let drained = false;
                  try {
                     const first = await iterator.next();
                     expect(first.done).toBe(false);
                     // The reader stops; the deadline still ends the statement.
                     await tick(3_500);
                     const status = sessionBroker()
                        .status()
                        .find((d) =>
                           d.connections.some(
                              (c) =>
                                 c.connection === "mssql_real_deadline_paused",
                           ),
                        );
                     // Before any cleanup, so the cleanup cannot pass it.
                     expect(status?.inUse ?? 0).toBe(0);
                     try {
                        for (;;) {
                           const r = await iterator.next();
                           if (r.done) {
                              drained = true;
                              return undefined;
                           }
                        }
                     } catch (e) {
                        drained = true;
                        return e;
                     }
                  } finally {
                     // An assertion that failed leaves the stream paused on
                     // its lease; give it back, or the close below waits.
                     if (!drained) await iterator.return?.(undefined);
                  }
               },
            );
            expect(rest).toBeInstanceOf(Error);
         } finally {
            await connection.close();
         }
      });

      it("closes a session whose reset fails (EXECUTE AS), and the next caller gets a clean one", async () => {
         const connection = realConnection("mssql_real_execute_as");
         const pool = connection.brokeredPool();
         let lent: TdsConnection | undefined;
         try {
            lent = await (
               pool as unknown as {
                  acquire: (r: unknown) => Promise<TdsConnection>;
               }
            ).acquire(undefined);
            const held = lent;
            const { Request } = createRequire(import.meta.url)("tedious") as {
               Request: new (
                  sql: string,
                  cb: (err?: Error) => void,
               ) => TdsRequest;
            };
            let connectionId = "";
            await new Promise<void>((resolve, reject) => {
               const request = new Request(
                  "SELECT CAST(connection_id AS varchar(36)) AS id FROM sys.dm_exec_connections WHERE session_id = @@SPID; EXECUTE AS USER = 'guest'",
                  (err) => (err ? reject(err) : resolve()),
               );
               request.on("row", (columns: { value: unknown }[]) => {
                  connectionId = String(columns[0].value);
               });
               held.execSqlBatch(request);
            });
            pool.release(held);
            await tick(500);
            expect(held.closed).toBe(true);
            const [next] = (
               await connection.runRawSQL(
                  "SELECT (SELECT CAST(connection_id AS varchar(36)) FROM sys.dm_exec_connections WHERE session_id = @@SPID) AS id, USER_NAME() AS db_user",
               )
            ).rows as { id: string; db_user: string }[];
            expect(connectionId).not.toBe("");
            expect(next.id).not.toBe(connectionId);
            expect(next.db_user).toBe("dbo");
         } finally {
            if (lent) pool.release(lent);
            await connection.close();
         }
      });
      it("logs a connection test in fresh, though the live connection holds an idle session", async () => {
         const url = new URL(sqlserverUrl!);
         const sqlserverConnection = {
            server: url.hostname,
            port: Number(url.port || 1433),
            user: decodeURIComponent(url.username),
            password: decodeURIComponent(url.password),
            database: "master",
            trustServerCertificate: true,
         };
         const live = buildEnvironmentMalloyConfig(
            [
               {
                  name: "mssql_real_live_probe",
                  type: "sqlserver",
                  sqlserverConnection,
               } as never,
            ],
            "/tmp",
         );
         try {
            const connection =
               (await live.malloyConfig.connections.lookupConnection(
                  "mssql_real_live_probe",
               )) as EnvironmentSQLServerConnection;
            const [{ id: liveId }] = (
               await connection.runRawSQL(
                  "SELECT CAST(connection_id AS varchar(36)) AS id FROM sys.dm_exec_connections WHERE session_id = @@SPID",
               )
            ).rows as { id: string }[];
            const logins = () =>
               sessionBroker()
                  .status()
                  .find((d) =>
                     d.connections.some(
                        (c) => c.connection === "mssql_real_live_probe",
                     ),
                  )?.open;
            expect(logins()).toBe(1);
            const result = await testConnectionConfig({
               name: "mssql_real_probe_fresh",
               type: "sqlserver",
               sqlserverConnection,
            } as never);
            expect(result.status).toBe("ok");
            // The live connection's session is still the one it had, idle.
            const [{ id: after }] = (
               await connection.runRawSQL(
                  "SELECT CAST(connection_id AS varchar(36)) AS id FROM sys.dm_exec_connections WHERE session_id = @@SPID",
               )
            ).rows as { id: string }[];
            expect(after).toBe(liveId);
            expect(logins()).toBe(1);
            // A test with wrong credentials fails though the live session is idle.
            const refused = await testConnectionConfig({
               name: "mssql_real_probe_wrong",
               type: "sqlserver",
               sqlserverConnection: {
                  ...sqlserverConnection,
                  password: "not-the-password",
               },
            } as never);
            expect(refused.status).not.toBe("ok");
         } finally {
            await live.releaseConnections();
         }
      });
   },
);
