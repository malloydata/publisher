// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import { createRequire } from "module";
import type { components } from "../../api";
import { ConnectionError, ConnectionFailedError } from "../../errors";
import { installSettings } from "../../test_helpers/settings_env";
import { buildEnvironmentMalloyConfig } from "./connection";
import { databricksDriver } from "./databricks_driver";

/**
 * No statement runs on a Databricks session before its setup has finished, and
 * a session whose setup failed is never used: through the connection an
 * environment's lookup serves, over a stand-in for the driver's client.
 */

type ApiConnection = components["schemas"]["Connection"];

const DATABRICKS: ApiConnection = {
   name: "dbx",
   type: "databricks",
   databricksConnection: {
      host: "127.0.0.1",
      path: "/w",
      token: "t",
      defaultCatalog: "main",
      defaultSchema: "sales",
      setupSQL: "SET a = 1;\nSET b = 2",
   },
};

const SETUP = [
   "SET TIME ZONE 'UTC'",
   "USE CATALOG main",
   "USE SCHEMA sales",
   "SET a = 1",
   "SET b = 2",
];

const turn = (ms = 1) => new Promise((resolve) => setTimeout(resolve, ms));

/** A session that records its statements; each takes a turn of the event loop. */
class FakeSession {
   readonly statements: string[] = [];
   closed = false;
   async executeStatement(sql: string) {
      if (this.closed) throw new Error("Invalid SessionHandle");
      this.statements.push(sql);
      await turn();
      await held?.(sql);
      if (sql === failing) throw new Error("warehouse is starting");
      return {
         fetchAll: async () => [{ ok: 1 }],
         close: async () => undefined,
         cancel: async () => undefined,
      };
   }
   async close() {
      this.closed = true;
   }
}

let sessions: FakeSession[];
/** The statement that fails, on every session. */
let failing: string | undefined;
/** What a statement waits for after it was sent. */
let held: ((sql: string) => Promise<unknown>) | undefined;
let refused: Error | undefined;
let restore: () => void;

beforeEach(() => {
   sessions = [];
   failing = held = refused = undefined;
   const settings = installSettings();
   const prototype = databricksDriver.DBSQLClient.prototype;
   const { connect, openSession, close } = prototype;
   Object.assign(prototype, {
      connect: async () => {
         await turn();
         if (refused) throw refused;
      },
      openSession: async () => {
         const session = new FakeSession();
         sessions.push(session);
         return session;
      },
      close: async () => undefined,
   });
   restore = () => {
      Object.assign(prototype, { connect, openSession, close });
      settings.restore();
   };
});
afterEach(() => restore());

async function withConnection(
   use: (connection: {
      runSQL(
         sql: string,
         options?: { abortSignal?: AbortSignal },
      ): Promise<unknown>;
      close(): Promise<void>;
   }) => Promise<void>,
): Promise<void> {
   const environment = buildEnvironmentMalloyConfig([DATABRICKS], "/env");
   try {
      await use(
         await environment.malloyConfig.connections.lookupConnection("dbx"),
      );
   } finally {
      await environment.releaseConnections();
   }
}

const failureOf = (run: Promise<unknown>): Promise<Error> =>
   run.then(
      () => {
         throw new Error("it did not fail");
      },
      (error: Error) => error,
   );

describe("a Databricks session's setup", () => {
   it.each([
      ["the default schema", "USE SCHEMA sales"],
      ["a statement of setupSQL", "SET a = 1"],
   ])(
      "runs whole on a new session after %s failed",
      async (_what, statement) => {
         await withConnection(async (connection) => {
            failing = statement;
            const error = await failureOf(connection.runSQL("SELECT 1"));
            expect(error.message).toBe(
               "Databricks SQL error: warehouse is starting",
            );
            expect(sessions[0].statements).toEqual(
               SETUP.slice(0, SETUP.indexOf(statement) + 1),
            );
            expect(sessions[0].closed).toBe(true);

            // It fails as long as the setup does, each time on a new session.
            await failureOf(connection.runSQL("SELECT 2"));
            failing = undefined;
            await connection.runSQL("SELECT 3");
            await connection.runSQL("SELECT 4");
            expect(sessions).toHaveLength(3);
            expect(sessions[1].statements).not.toContain("SELECT 2");
            expect(sessions[2].statements).toEqual([
               ...SETUP,
               "SELECT 3",
               "SELECT 4",
            ]);
         });
      },
   );

   it("is over before a statement that arrives while it runs", async () => {
      await withConnection(async (connection) => {
         const first = connection.runSQL("SELECT 1");
         while (!sessions[0]?.statements.length) await turn();
         await Promise.all([first, connection.runSQL("SELECT 2")]);
         expect(sessions).toHaveLength(1);
         expect(sessions[0].statements).toEqual([
            ...SETUP,
            "SELECT 1",
            "SELECT 2",
         ]);
      });
   });

   it("is over before any of the statements that arrive at once while it is slow", async () => {
      await withConnection(async (connection) => {
         let release = () => {};
         const gate = new Promise<void>((resolve) => (release = resolve));
         held = async (sql) => {
            if (sql === SETUP[0]) await gate;
         };
         const opening = connection.runSQL("SELECT 0");
         while (!sessions[0]?.statements.length) await turn();
         const all = ["SELECT 1", "SELECT 2", "SELECT 3"];
         const answers = Promise.all(all.map((sql) => connection.runSQL(sql)));
         await turn(20);
         expect(sessions[0].statements).toEqual(SETUP.slice(0, 1));
         release();
         await Promise.all([opening, answers]);
         expect(sessions).toHaveLength(1);
         expect(sessions[0].statements).toEqual([...SETUP, "SELECT 0", ...all]);
      });
   });

   it("fails every statement that waits on it, and opens one session for the next ones", async () => {
      await withConnection(async (connection) => {
         failing = "USE CATALOG main";
         const run = (n: number) =>
            Array.from({ length: n }, (_, i) =>
               connection.runSQL(`SELECT ${i}`),
            );
         for (const error of await Promise.all(run(20).map(failureOf))) {
            expect(error.message).toBe(
               "Databricks SQL error: warehouse is starting",
            );
         }
         expect(sessions).toHaveLength(1);
         failing = undefined;
         await Promise.all(run(20));
         expect(sessions).toHaveLength(2);
         expect(sessions[1].statements.slice(0, SETUP.length)).toEqual(SETUP);
      });
   });

   it("is over before the schema read of a SQL text, which sends what it did", async () => {
      await withConnection(async (connection) => {
         const { fetchSelectSchema } = connection as unknown as {
            fetchSelectSchema(ref: object): Promise<unknown>;
         };
         await fetchSelectSchema.call(connection, { selectStr: "SELECT 1" });
         expect(sessions).toHaveLength(1);
         const [view, describe, drop, ...rest] = sessions[0].statements.slice(
            SETUP.length,
         );
         expect(sessions[0].statements.slice(0, SETUP.length)).toEqual(SETUP);
         expect(view).toStartWith("CREATE OR REPLACE TEMPORARY VIEW");
         expect(describe).toStartWith("DESCRIBE TABLE");
         expect(drop).toStartWith("DROP VIEW");
         expect(rest).toEqual([]);
      });
   });

   it("is the connection's fault when it fails, never the statement's", async () => {
      await withConnection(async (connection) => {
         failing = "SET b = 2";
         const error = await failureOf(connection.runSQL("SELECT 1"));
         expect(error).toBeInstanceOf(ConnectionError);
         expect((error as ConnectionError).callerSafe).toBe(false);

         failing = undefined;
         refused = Object.assign(
            new Error("connect ECONNREFUSED 127.0.0.1:443"),
            { code: "ECONNREFUSED" },
         );
         expect(await failureOf(connection.runSQL("SELECT 1"))).toBeInstanceOf(
            ConnectionFailedError,
         );

         refused = undefined;
         failing = "SELECT 1";
         const own = await failureOf(connection.runSQL("SELECT 1"));
         expect(own).not.toBeInstanceOf(ConnectionError);
         expect(own.message).toBe(
            "Databricks SQL error: warehouse is starting",
         );
      });
   });

   it("lets a statement that is cancelled go at once, and goes on for the others", async () => {
      await withConnection(async (connection) => {
         let release = () => {};
         const gate = new Promise<void>((resolve) => (release = resolve));
         held = async (sql) => {
            if (sql === "USE CATALOG main") await gate;
         };
         const cancel = new AbortController();
         const cancelled = failureOf(
            connection.runSQL("SELECT 1", { abortSignal: cancel.signal }),
         );
         const other = connection.runSQL("SELECT 2");
         while (sessions[0]?.statements.length !== 2) await turn();
         cancel.abort();
         expect((await cancelled).message).toBe(
            "Databricks SQL error: Databricks query was aborted before it started.",
         );
         release();
         await other;
         expect(sessions).toHaveLength(1);
         expect(sessions[0].statements).toEqual([...SETUP, "SELECT 2"]);
      });
   });

   it("runs whole on a new session after the connection was closed, and never on one opened since", async () => {
      await withConnection(async (connection) => {
         await connection.runSQL("SELECT 1");
         await connection.close();
         expect(sessions[0].closed).toBe(true);
         // Closed while a setup runs: its statements are not sent on the next session.
         let release = () => {};
         const gate = new Promise<void>((resolve) => (release = resolve));
         held = async (sql) => {
            if (sql === "USE SCHEMA sales" && sessions.length === 2) await gate;
         };
         const waiting = failureOf(connection.runSQL("SELECT 2"));
         while (sessions[1]?.statements.length !== 3) await turn();
         await connection.close();
         const next = connection.runSQL("SELECT 3");
         await turn(5);
         release();
         expect((await waiting).message).toContain("The connection was closed");
         await next;
         expect(sessions).toHaveLength(3);
         expect(sessions[1].statements).toEqual(SETUP.slice(0, 3));
         expect(sessions[1].closed).toBe(true);
         expect(sessions[2].statements).toEqual([...SETUP, "SELECT 3"]);
      });
   });

   it("is still not waited for by the connector itself", () => {
      // When this fails, Malloy changed how a session is opened: if it now
      // waits for the setup and drops a session whose setup failed, remove
      // databricks_session_setup.ts; if not, fit that file to the new shape.
      const source = fs.readFileSync(
         createRequire(
            createRequire(import.meta.url).resolve("@malloydata/db-databricks"),
         ).resolve("./databricks_connection.js"),
         "utf8",
      );
      const method = (name: string) =>
         source.match(
            new RegExp(`^    async ${name}\\([^]*?\\n    }\\n`, "m"),
         )?.[0] ?? "";
      expect(method("ensureConnected")).toMatch(
         /if \(this\.session\) {\s*return;/,
      );
      expect(method("doConnect")).toMatch(
         /this\.session = await this\.client\.openSession\(\);[^]*await this\.executeRaw\(/,
      );
      expect(method("doConnect")).not.toContain("catch");
      expect(method("executeRaw")).toContain("await this.ensureConnected();");
      expect(method("runRawSQL")).toContain("Databricks SQL error: ");
   });
});
