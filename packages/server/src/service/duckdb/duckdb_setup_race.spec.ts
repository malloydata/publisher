// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Two connections that open one locked DuckDB instance at once: one sets it up
 * and locks it, the other joins it. The overlap is forced by holding setup
 * statements, never by timing.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
// Installs every patch on db-duckdb, in production's order.
import "../connections/connection";
import { withDuckDBIsolationScope } from "./duckdb_instance_sharing";
import {
   duckDBInstanceOf,
   isInstanceLocked,
   localLockedDuckDBOptions,
   runExclusiveOnDuckDBInstance,
   runInternalSQL,
   sandboxedDuckDBOptions,
} from "./duckdb_lockdown";

interface Internals {
   connecting: Promise<void>;
   setup(): Promise<void>;
   runDuckDBQuery(sql: string): Promise<unknown>;
}
const internals = (connection: DuckDBConnection) =>
   connection as unknown as Internals;

let root: string;
const opened: DuckDBConnection[] = [];

beforeEach(() => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "setup-race-"));
   fs.writeFileSync(path.join(root, "rows.csv"), "a\n1\n2\n");
});

afterEach(async () => {
   for (const connection of opened.splice(0)) await connection.close();
   fs.rmSync(root, { recursive: true, force: true });
});

/** A connection open on the shared instance, its setup not yet run. */
async function open(
   options: Record<string, unknown>,
): Promise<DuckDBConnection> {
   const connection = withDuckDBIsolationScope(
      { owner: "package", root, kind: "sandbox" },
      () =>
         new DuckDBConnection({
            name: "duckdb",
            databasePath: ":memory:",
            ...options,
         }),
   );
   opened.push(connection);
   await internals(connection).connecting;
   return connection;
}

/** Holds `connection`'s setup statements until the returned release. */
function holdSetup(connection: DuckDBConnection): () => void {
   const target = internals(connection);
   const run = target.runDuckDBQuery;
   let release!: () => void;
   const held = new Promise<void>((resolve) => {
      release = resolve;
   });
   target.runDuckDBQuery = async function (sql) {
      await held;
      return run.call(this, sql);
   };
   return release;
}

/** Fails `connection`'s setup statements that start with `sql`, until the returned restore. */
function failSetup(connection: DuckDBConnection, sql: string): () => void {
   const target = internals(connection);
   const run = target.runDuckDBQuery;
   target.runDuckDBQuery = function (statement) {
      return statement.startsWith(sql)
         ? Promise.reject(new Error("setup failed"))
         : run.call(this, statement);
   };
   return () => {
      target.runDuckDBQuery = run;
   };
}

/** Every macrotask already queued has run: a started setup is at its first wait. */
const settle = () => new Promise<void>((resolve) => setImmediate(resolve));

const setting = async (connection: DuckDBConnection, name: string) =>
   (await runInternalSQL(connection, `SELECT current_setting('${name}') AS v`))
      .rows[0].v;

/** Locked, confined to its root, and with the session defaults a setup gives. */
async function expectSetUp(connection: DuckDBConnection): Promise<void> {
   expect(await setting(connection, "lock_configuration")).toBe(true);
   expect(isInstanceLocked(connection)).toBe(true);
   expect(await setting(connection, "enable_external_access")).toBe(false);
   expect(await setting(connection, "TimeZone")).toBe("UTC");
   // A relative path resolves against the root, and nothing outside it reads.
   expect(
      (await connection.runSQL("SELECT count(*)::INT AS n FROM 'rows.csv'"))
         .rows[0].n,
   ).toBe(2);
   const outside = `${root}-outside.csv`;
   fs.writeFileSync(outside, "a\n1\n");
   try {
      await expect(
         connection.runSQL(`SELECT * FROM '${outside}'`),
      ).rejects.toThrow();
   } finally {
      fs.rmSync(outside, { force: true });
   }
}

/**
 * Start the others' setups while `first`'s is held, and hold every statement
 * they send until the first has finished: without the setup lock each has
 * already found the instance unlocked, and its statements are refused.
 */
async function overlap(
   first: DuckDBConnection,
   rest: DuckDBConnection[],
): Promise<string[]> {
   const release = holdSetup(first);
   const firstUp = internals(first).setup();
   const releases = rest.map(holdSetup);
   const restUp = rest.map((connection) => internals(connection).setup());
   await settle();
   release();
   const [done] = await Promise.allSettled([firstUp]);
   for (const releaseRest of releases) releaseRest();
   return [done, ...(await Promise.allSettled(restUp))].map((r) =>
      r.status === "fulfilled" ? "ok" : String(r.reason),
   );
}

describe("connections opening one locked DuckDB instance at once", () => {
   it("all end on one instance, confined and fully set up", async () => {
      const options = sandboxedDuckDBOptions(root);
      const [first, second, third] = [
         await open(options),
         await open(options),
         await open(options),
      ];
      expect(duckDBInstanceOf(second)).toBe(duckDBInstanceOf(first)!);
      expect(await overlap(first, [second, third])).toEqual(["ok", "ok", "ok"]);
      for (const connection of [first, second, third]) {
         await expectSetUp(connection);
      }
   });

   it("each run their own setupSQL", async () => {
      const options = {
         ...localLockedDuckDBOptions(root),
         setupSQL: "CREATE TEMP TABLE mine AS SELECT 7 AS n",
      };
      const [first, second] = [await open(options), await open(options)];
      expect(await overlap(first, [second])).toEqual(["ok", "ok"]);
      for (const connection of [first, second]) {
         await expectSetUp(connection);
         expect((await connection.runSQL("SELECT n FROM mine")).rows[0].n).toBe(
            7,
         );
      }
   });

   it("hand on after a setup that fails, which its connection's next statement tries again", async () => {
      const options = sandboxedDuckDBOptions(root);
      const [first, second] = [await open(options), await open(options)];
      const restore = failSetup(first, "SET");
      const firstUp = internals(first).setup();
      const secondUp = internals(second).setup();
      await expect(firstUp).rejects.toThrow("setup failed");
      await secondUp;
      await expectSetUp(second);
      restore();
      await expectSetUp(first);
   });

   it("are all refused on an instance whose setup failed just before the lock, until it is opened anew", async () => {
      const options = sandboxedDuckDBOptions(root);
      const [first, second] = [await open(options), await open(options)];
      const restore = failSetup(first, "SET lock_configuration");
      const firstUp = internals(first).setup();
      const secondUp = internals(second).setup();
      await expect(firstUp).rejects.toThrow("setup failed");
      await expect(secondUp).rejects.toThrow();
      restore();
      // Set up only partway: neither connection answers on it.
      expect(isInstanceLocked(second)).toBe(false);
      for (const connection of [first, second]) {
         await expect(connection.runSQL("SELECT 1")).rejects.toThrow();
         await connection.close();
      }
      await expectSetUp(await open(options));
   });

   it("does not run a setupSQL again after it failed", async () => {
      const connection = await open({
         ...localLockedDuckDBOptions(root),
         setupSQL: "SELECT * FROM no_such_table",
      });
      let runs = 0;
      const target = internals(connection);
      const run = target.runDuckDBQuery;
      target.runDuckDBQuery = function (sql) {
         if (sql.includes("no_such_table")) runs++;
         return run.call(this, sql);
      };
      for (let i = 0; i < 2; i++) {
         await expect(connection.runSQL("SELECT 1")).rejects.toThrow(
            "no_such_table",
         );
      }
      expect(runs).toBe(1);
   });

   it("do not deadlock with a holder of the instance's lane that waits for a queued setup", async () => {
      const options = sandboxedDuckDBOptions(root);
      const [first, second] = [await open(options), await open(options)];
      const release = holdSetup(first);
      const firstUp = internals(first).setup();
      // Another caller starts the second's setup, which queues.
      const secondUp = internals(second).setup();
      await settle();
      const inLane = runExclusiveOnDuckDBInstance(second, () =>
         second.runSQL("SELECT 1 AS n"),
      );
      await settle();
      release();
      await firstUp;
      await secondUp;
      expect((await inLane).rows).toEqual([{ n: 1 }]);
   });
});
