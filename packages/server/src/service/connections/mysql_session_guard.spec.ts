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
import { EventEmitter } from "events";
import { createRequire } from "module";
import type { components } from "../../api";
import { installSettings } from "../../test_helpers/settings_env";
import { buildEnvironmentMalloyConfig } from "./connection";
import { MYSQL_SESSION_SETUP_SQL } from "./types/mysql";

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

/**
 * A session that records its statements and fails the setup when told to.
 * Once killed it refuses every statement, as mysql2 does.
 */
class FakeSession extends EventEmitter {
   readonly statements: string[] = [];
   destroyed = false;
   /** mysql2's connection under the promise session. */
   readonly connection: { _fatalError?: Error; _closing?: boolean } = {};
   constructor(private readonly failSetup: boolean) {
      super();
   }
   async query(sql: string): Promise<[unknown[], unknown[]]> {
      if (this.destroyed || this.connection._fatalError) {
         throw new Error(
            "Can't add new command when connection is in closed state",
         );
      }
      this.statements.push(sql);
      if (sql.includes("SLEEP")) {
         // Runs until the server closes the session.
         await new Promise((_resolve, reject) => {
            this.inFlight = reject;
         });
      }
      // A turn of the event loop, so a concurrent caller can interleave.
      await new Promise((resolve) => setTimeout(resolve, 1));
      if (this.failSetup && sql === MYSQL_SESSION_SETUP_SQL) {
         throw new Error(`Access denied for user 'reader' (${PASSWORD})`);
      }
      return [[{ ok: 1 }], []];
   }
   private inFlight?: (error: Error) => void;
   /**
    * The server closes the session, as mysql2 sees it: `end`, then the
    * statement in flight fails, unless the session was already closing.
    */
   serverClose(): void {
      this.emit("end");
      if (this.connection._closing) return;
      this.connection._fatalError = new Error("Connection lost");
      this.inFlight?.(
         new Error("Connection lost: The server closed the connection."),
      );
   }
   destroy(): void {
      this.destroyed = true;
      this.connection._closing = true;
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
let refuseOpen = false;
let spy: ReturnType<typeof spyOn>;

beforeAll(() => {
   restoreSettings = installSettings().restore;
   spy = spyOn(mysql2, "createConnection").mockImplementation((async () => {
      if (refuseOpen) {
         throw Object.assign(
            new Error(`Access denied for user 'reader' (${PASSWORD})`),
            { code: "ER_ACCESS_DENIED_ERROR", fatal: true },
         );
      }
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
   refuseOpen = false;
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

   it("replaces a session the server closed, and runs the setup on the new one", async () => {
      const { environment, connection } = await served();
      try {
         await connection.runSQL("SELECT 1");
         // Killed with a fatal error on the session, and an `error` event.
         sessions[0].connection._fatalError = new Error("Connection lost");
         sessions[0].emit("error", sessions[0].connection._fatalError);
         await connection.runSQL("SELECT 2");
         // Killed with no event: found failed when the next statement asks.
         sessions[1].connection._fatalError = new Error("Connection lost");
         await connection.runSQL("SELECT 3");
         // Ended by the server.
         sessions[2].emit("end");
         await connection.runSQL("SELECT 4");

         expect(sessions).toHaveLength(4);
         // Only the session found failed at use is destroyed; one that
         // reported its own close is detached and left to mysql2.
         expect(sessions.slice(0, 3).map((s) => s.destroyed)).toEqual([
            false,
            true,
            false,
         ]);
         sessions.forEach((session, k) => {
            const statements = session.statements;
            const setup = statements.indexOf(MYSQL_SESSION_SETUP_SQL);
            expect(setup).toBeGreaterThanOrEqual(0);
            expect(statements.indexOf(`SELECT ${k + 1}`)).toBeGreaterThan(
               setup,
            );
         });
      } finally {
         await environment.releaseConnections();
      }
   });

   it("names the connection when a session cannot be opened, redacted, its cause kept", async () => {
      refuseOpen = true;
      const { environment, connection } = await served();
      try {
         const error = await connection
            .runSQL("SELECT 1")
            .then(() => undefined)
            .catch((e: Error) => e);
         expect(error?.message).toStartWith(
            'MySQL connection "my" could not open a session:',
         );
         expect(error?.message).not.toContain(PASSWORD);
         const cause = error?.cause as Error & { code?: string };
         expect(cause.code).toBe("ER_ACCESS_DENIED_ERROR");
         expect(cause.message).not.toContain(PASSWORD);

         refuseOpen = false;
         await connection.runSQL("SELECT 2");
         expect(sessions).toHaveLength(1);
      } finally {
         await environment.releaseConnections();
      }
   });

   it("fails a statement in flight when the server closes its session, then opens a new one", async () => {
      const { environment, connection } = await served();
      try {
         await connection.runSQL("SELECT 1");
         const started = Date.now();
         const running = connection
            .runSQL("SELECT SLEEP(5)")
            .then(() => "finished")
            .catch((e: Error) => e.message);
         await new Promise((resolve) => setTimeout(resolve, 5));
         sessions[0].serverClose();
         expect(await running).toContain("Connection lost");
         expect(Date.now() - started).toBeLessThan(1000);

         await connection.runSQL("SELECT 2");
         expect(sessions).toHaveLength(2);
         const statements = sessions[1].statements;
         expect(statements.indexOf("SELECT 2")).toBeGreaterThan(
            statements.indexOf(MYSQL_SESSION_SETUP_SQL),
         );
         expect(
            statements.indexOf(MYSQL_SESSION_SETUP_SQL),
         ).toBeGreaterThanOrEqual(0);
      } finally {
         await environment.releaseConnections();
      }
   });

   it("keeps a session whose setup is running until that setup settles", async () => {
      failNext = [true];
      const { environment, connection } = await served();
      try {
         const run = (sql: string) =>
            connection
               .runSQL(sql)
               .then(() => "finished")
               .catch((e: Error) => e.message);
         const first = run("SELECT 1");
         // The session fails while its setup runs, and another statement
         // arrives: it waits on that setup rather than replacing the session.
         await new Promise((resolve) => setTimeout(resolve, 0));
         sessions[0].connection._fatalError = new Error("Connection lost");
         const second = run("SELECT 2");
         expect(await first).toStartWith(
            'MySQL connection "my" could not set up its session',
         );
         expect(await second).toBe(await first);
         expect(sessions).toHaveLength(1);
         expect(sessions[0].destroyed).toBe(true);

         await connection.runSQL("SELECT 3");
         expect(sessions).toHaveLength(2);
         const statements = sessions[1].statements;
         expect(
            statements.filter((x) => x === MYSQL_SESSION_SETUP_SQL),
         ).toHaveLength(1);
         expect(statements.at(-1)).toBe("SELECT 3");
      } finally {
         await environment.releaseConnections();
      }
   });
});
