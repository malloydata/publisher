// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { createRequire } from "module";
import type { components } from "../api";
import { installSettings } from "../test_helpers/settings_env";
import { buildEnvironmentMalloyConfig } from "./connection";
import { MYSQL_SESSION_SETUP_SQL } from "./dialects/mysql";

/**
 * A MySQL session never serves a statement before its setup has run, and a
 * session whose setup failed is destroyed, never reused: through the
 * connection an environment's lookup serves, over a stand-in for the
 * driver's sessions.
 */

type ApiConnection = components["schemas"]["Connection"];

const PASSWORD = "madeup-pw-5521";

const MYSQL: ApiConnection = {
   name: "my",
   type: "mysql",
   mysqlConnection: {
      host: "my.example.invalid",
      port: 3306,
      database: "sales",
      user: "reader",
      password: PASSWORD,
   },
};

/** A session that records its statements and fails the setup when told to. */
class FakeSession {
   readonly statements: string[] = [];
   destroyed = false;
   constructor(private readonly failSetup: boolean) {}
   async query(sql: string): Promise<[unknown[], unknown[]]> {
      if (this.destroyed) throw new Error("query on a destroyed session");
      this.statements.push(sql);
      // A turn of the event loop, so a concurrent caller can interleave.
      await new Promise((resolve) => setTimeout(resolve, 1));
      if (this.failSetup && sql === MYSQL_SESSION_SETUP_SQL) {
         throw new Error(`Access denied for user 'reader' (${PASSWORD})`);
      }
      return [[{ ok: 1 }], []];
   }
   destroy(): void {
      this.destroyed = true;
   }
   end(): void {}
}

// The driver's own `mysql2/promise`: it reads `createConnection` from these
// exports each time it opens a session.
const mysql2 = createRequire(
   createRequire(import.meta.url).resolve("@malloydata/db-mysql"),
)("mysql2/promise") as { createConnection: () => Promise<unknown> };

let restoreSettings: () => void;
let sessions: FakeSession[];
let failNext: boolean[];
let spy: ReturnType<typeof spyOn>;

beforeAll(() => {
   restoreSettings = installSettings().restore;
   spy = spyOn(mysql2, "createConnection").mockImplementation((async () => {
      const session = new FakeSession(failNext.shift() ?? false);
      sessions.push(session);
      return session;
   }) as never);
});
afterAll(() => {
   spy.mockRestore();
   restoreSettings();
});
afterEach(() => {
   sessions = [];
   failNext = [];
});
sessions = [];
failNext = [];

async function served() {
   const environment = buildEnvironmentMalloyConfig([MYSQL], "/env");
   const connection =
      await environment.malloyConfig.connections.lookupConnection("my");
   return { environment, connection };
}

describe("a MySQL session's setup fails closed", () => {
   it("runs no statement on a session whose setup failed", async () => {
      failNext = [true];
      const { environment, connection } = await served();
      try {
         const failure = await connection
            .runSQL("SELECT 1")
            .then(() => undefined)
            .catch((error: Error) => error.message);
         expect(failure).toStartWith(
            'MySQL connection "my" could not set up its session, so the session was closed:',
         );
         expect(failure).not.toContain(PASSWORD);
         const [first] = sessions;
         expect(first.destroyed).toBe(true);
         expect(first.statements).not.toContain("SELECT 1");

         // The next statement opens a new session and runs the setup first.
         await connection.runSQL("SELECT 2");
         expect(sessions).toHaveLength(2);
         const second = sessions[1].statements;
         expect(second.indexOf(MYSQL_SESSION_SETUP_SQL)).toBeGreaterThanOrEqual(
            0,
         );
         expect(second.at(-1)).toBe("SELECT 2");
         expect(second.indexOf(MYSQL_SESSION_SETUP_SQL)).toBeLessThan(
            second.indexOf("SELECT 2"),
         );
      } finally {
         await environment.releaseConnections();
      }
   });

   it("holds concurrent statements until the setup has run", async () => {
      const { environment, connection } = await served();
      try {
         await Promise.all([
            connection.runSQL("SELECT 1"),
            connection.runSQL("SELECT 2"),
         ]);
         expect(sessions).toHaveLength(1);
         const statements = sessions[0].statements;
         const setup = statements.indexOf(MYSQL_SESSION_SETUP_SQL);
         expect(setup).toBeGreaterThanOrEqual(0);
         expect(statements.indexOf("SELECT 1")).toBeGreaterThan(setup);
         expect(statements.indexOf("SELECT 2")).toBeGreaterThan(setup);
      } finally {
         await environment.releaseConnections();
      }
   });
});
