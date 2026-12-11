// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import net from "node:net";
import { BrokeredPgPool, postgresTarget } from "./postgres_sessions";
import { SessionBroker } from "./broker";
import { postgresSessionDriver, type PgSession } from "./postgres_sessions";
import { withSessionScope } from "./scope";
import { EnvironmentPooledPostgresConnection } from "../connection";

describe("the database a Postgres connection reaches", () => {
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

   it("defaults the database to the login role, as Postgres does", () => {
      expect(postgresTarget({ host: "h", user: "alice" })).toEqual({
         host: "h",
         port: 5432,
         database: "alice",
      });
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
         expect(Date.now() - started).toBeLessThan(5_000);
      } finally {
         silent.close();
      }
   });
});

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!url)("a brokered Postgres statement", () => {
   it("is cancelled on the database when its scope aborts, and its session destroyed", async () => {
      const broker = new SessionBroker(() => ({
         perDatabase: 2,
         total: 64,
         waitMs: 5_000,
         queueMax: 10,
         idleMs: 10_000,
         maxLifetimeMs: 0,
         loginsPerSecond: 100,
         loginBurst: 100,
         statementsPerDatabase: undefined,
         breaker: true,
      }));
      const member = broker.register<PgSession>({
         databaseKey: "cancel-spec",
         groupKey: "g",
         connectionName: "pg",
         reuse: true,
         driver: postgresSessionDriver({
            clientConfig: { connectionString: url },
            setup: async () => undefined,
         }),
      });
      const pool = new BrokeredPgPool(member);
      const controller = new AbortController();
      const started = Date.now();
      const sleeping = withSessionScope({ signal: controller.signal }, () =>
         pool.query("SELECT pg_sleep(30)"),
      ).catch((err: { code?: string }) => err);
      setTimeout(() => controller.abort(), 300);
      const err = (await sleeping) as { code?: string; message?: string };
      // Cancelled by the server (57014), or the session closed under it.
      expect(Date.now() - started).toBeLessThan(5_000);
      expect(err).toBeInstanceOf(Error);
      // A fresh session for the next statement: the cancelled one is gone.
      const next = await pool.query("SELECT 1 AS one");
      expect((next as { rows: unknown[] }).rows).toEqual([{ one: 1 }]);
      await pool.end();
   });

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
         // As Malloy's .sql() schema read does, on the session it was lent.
         await connection.connectionSetup(client);
         const { rows } = await client.query(
            "SELECT current_setting('statement_timeout') AS t",
         );
         expect(rows).toEqual([{ t: "30s" }]);
         await client.end();
      } finally {
         await connection.close();
      }
   });
});
