// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Connections that open one no-file DuckDB instance in the same tick end on a
 * single instance, fully set up. Covers both a sandbox (Malloy locks it from
 * its options) and a connection Publisher locks itself with
 * lockDownDuckDBSession (a DuckLake, MotherDuck), and the check after a
 * sandbox's setup, which refuses a connection whose setup is incomplete.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
// Installs every patch on db-duckdb, in production's order.
import "../connections/connection";
import { withDuckDBIsolationScope } from "./duckdb_instance_sharing";
import { boundDuckDBInstanceOf } from "./duckdb_hard_close";
import {
   lockDownDuckDBSession,
   localLockedDuckDBOptions,
   runInternalSQL,
   sandboxedDuckDBOptions,
} from "./duckdb_lockdown";

let root: string;
let outside: string;

beforeEach(() => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "setup-overlap-"));
   outside = root + "-outside.csv";
   fs.writeFileSync(outside, "a\n42\n");
});
afterEach(() => {
   fs.rmSync(root, { recursive: true, force: true });
   fs.rmSync(outside, { force: true });
});

const mk = (options: Record<string, unknown>): DuckDBConnection =>
   withDuckDBIsolationScope(
      { owner: "package", root, kind: "sandbox" },
      () =>
         new DuckDBConnection({
            name: "duckdb",
            databasePath: ":memory:",
            ...options,
         }),
   ) as DuckDBConnection;

const setting = async (c: DuckDBConnection, name: string): Promise<unknown> =>
   (
      (await runInternalSQL(
         c,
         `SELECT current_setting('${name}') AS v`,
      )) as unknown as { rows: { v: unknown }[] }
   ).rows[0].v;

/** Locked, external access off on its own handle, and nothing outside the root reads. */
const confinement = async (c: DuckDBConnection): Promise<string> => {
   try {
      await c.runSQL("SELECT 1 AS n");
   } catch (error) {
      return "refused:" + String(error).slice(0, 60);
   }
   let outsideRead = "no";
   try {
      if ((await c.runSQL(`SELECT * FROM '${outside}'`)).rows.length)
         outsideRead = "yes";
   } catch {
      // refused, as it should be
   }
   return `lock=${await setting(c, "lock_configuration")} ext=${await setting(
      c,
      "enable_external_access",
   )} outside=${outsideRead}`;
};
const CONFINED = "lock=true ext=false outside=no";

type RunDuckDBQuery = { runDuckDBQuery: (sql: string) => Promise<unknown> };
const tally = (xs: string[]): string =>
   JSON.stringify(
      xs.reduce((m: Record<string, number>, x) => {
         m[x] = (m[x] ?? 0) + 1;
         return m;
      }, {}),
   );

for (const [name, optionsOf] of [
   ["sandboxed", () => sandboxedDuckDBOptions(root)],
   ["local", () => localLockedDuckDBOptions(root)],
] as const) {
   it(`${name}: twelve opens in one tick share one confined instance`, async () => {
      const got: string[] = [];
      let instancesPerRound = 0;
      const rounds = 12;
      for (let r = 0; r < rounds; r++) {
         // Built in one tick, with no await between them: without the shared
         // open each would register its own instance.
         const connections = Array.from({ length: 12 }, () => mk(optionsOf()));
         got.push(...(await Promise.all(connections.map(confinement))));
         instancesPerRound += new Set(
            connections.map((c) => boundDuckDBInstanceOf(c)),
         ).size;
         for (const c of connections) await c.close();
      }
      expect(tally(got)).toBe(JSON.stringify({ [CONFINED]: 12 * rounds }));
      expect(instancesPerRound / rounds).toBe(1);
   });
}

it("a connection Publisher locks itself: two cold opens share one locked instance", async () => {
   // No lockConfiguration in the options: Publisher locks the session itself
   // with lockDownDuckDBSession, as it does for a DuckLake, after a first
   // statement. Two opened in the same tick must still end on one instance.
   const got: string[] = [];
   const rounds = 40;
   for (let r = 0; r < rounds; r++) {
      const a = mk({ workingDirectory: root });
      const pa = a
         .runSQL("SELECT 1 AS n")
         .then(() => lockDownDuckDBSession(a, {}));
      const b = mk({ workingDirectory: root });
      const pb = b
         .runSQL("SELECT 1 AS n")
         .then(() => lockDownDuckDBSession(b, {}));
      await Promise.all([pa, pb]);
      const one = boundDuckDBInstanceOf(a) === boundDuckDBInstanceOf(b);
      got.push(
         `one=${one} a=${await setting(a, "enable_external_access")} b=${await setting(b, "enable_external_access")}`,
      );
      await a.close();
      await b.close();
   }
   expect(tally(got)).toBe(
      JSON.stringify({ "one=true a=false b=false": rounds }),
   );
});

it("a sandbox whose setup is incomplete is refused", async () => {
   // Drop one of the setup's statements: the check after it must refuse.
   const a = mk(sandboxedDuckDBOptions(root));
   const run = (a as unknown as RunDuckDBQuery).runDuckDBQuery;
   (a as unknown as RunDuckDBQuery).runDuckDBQuery = async function (
      this: unknown,
      sql: string,
   ) {
      if (/enable_external_access\s*=/.test(sql))
         return { rows: [], totalRows: 0 };
      return run.call(this, sql);
   };
   await expect(a.runSQL("SELECT 1 AS n")).rejects.toThrow();
   await a.close();
});

it("the check after a setup refuses when its own read returns no row", async () => {
   const a = mk(sandboxedDuckDBOptions(root));
   const run = (a as unknown as RunDuckDBQuery).runDuckDBQuery;
   (a as unknown as RunDuckDBQuery).runDuckDBQuery = async function (
      this: unknown,
      sql: string,
   ) {
      if (/current_setting\('enable_external_access'\) AS v/.test(sql))
         return { rows: [], totalRows: 0 };
      return run.call(this, sql);
   };
   await expect(a.runSQL("SELECT 1 AS n")).rejects.toThrow();
   await a.close();
});
