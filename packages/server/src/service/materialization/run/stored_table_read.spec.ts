// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A bind's read of its `storage=` tables (stored_table_read.ts): each entry's
 * columns read on a destination session of its own, read-only, the catalog
 * as it is now. A plain DuckDB destination file stands in for the
 * destination.
 */

import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { components } from "../../../api";
import { storageDestinationRoot } from "../../connection_config";
import * as connection from "../../connection";
import * as lockdown from "../../duckdb_lockdown";
import { logger } from "../../../logger";
import type { ManifestEntry, ObservedColumns } from "../domain/types";
import { readOneTable } from "./database_column_read";
import {
   createIsolatedBuildSession,
   type IsolatedSessionConnection,
} from "./materialization_build_session";
import {
   readStoredEntries,
   settleAbandonedReadsForTests,
   type StoredTableSite,
} from "./stored_table_read";

type ApiConnection = components["schemas"]["Connection"];

const environmentPath = mkdtempSync(join(tmpdir(), "stored-table-read-"));
afterAll(() => rmSync(environmentPath, { recursive: true, force: true }));
// A read a spec abandons marks its destination still closing, per process,
// until its session closes: wait for that before the next spec reads the
// same destination, however long the close takes on this platform.
afterEach(() => settleAbandonedReadsForTests(), 60_000);

/**
 * The bound a spec of a stalled read gives each bind: long enough for the
 * session to open and reach its stalled statement on every platform (on
 * the Windows runner opening one can take longer than a short bound, and
 * the read was then abandoned while it attached, before the stall), so it
 * is the stall that the bind runs out of time on.
 */
const STALL_BUDGET_MS = 5_000;

/** Wait until `ok()`, polling, or fail after `ms`. */
async function until(ok: () => boolean, ms: number): Promise<void> {
   const deadline = Date.now() + ms;
   while (!ok()) {
      if (Date.now() > deadline) throw new Error(`not settled after ${ms}ms`);
      await new Promise((resolve) => setTimeout(resolve, 20));
   }
}

const destinations: Record<string, ApiConnection> = {
   lake: { name: "lake", type: "duckdb" } as ApiConnection,
   // Not a type a `storage=` destination may be.
   pg: { name: "pg", type: "postgres" } as ApiConnection,
};

const site: StoredTableSite = {
   getStorageDestination(name) {
      const d = destinations[name];
      if (!d) throw new Error(`no destination ${name}`);
      return d;
   },
   getEnvironmentPath: () => environmentPath,
};

/** Run `sql` against the destination's file, read-write, as a build would. */
async function writeLake(name: string, sql: string): Promise<void> {
   const root = storageDestinationRoot(environmentPath);
   mkdirSync(root, { recursive: true });
   const { session, dispose } = createIsolatedBuildSession("seed");
   try {
      await session.runSQL(`ATTACH '${join(root, `${name}.duckdb`)}' AS d`);
      await session.runSQL(sql.replaceAll("{t}", "d.main"));
      await session.runSQL("DETACH d");
   } finally {
      await dispose();
   }
}

function entry(
   physicalTableName: string,
   storageDestinationName?: string,
): ManifestEntry {
   return {
      sourceEntityId: physicalTableName,
      sourceName: physicalTableName,
      physicalTableName,
      ...(storageDestinationName ? { storageDestinationName } : {}),
   } as ManifestEntry;
}

function columnsOf(o: ObservedColumns | undefined) {
   if (!o || "unread" in o) throw new Error(`unread: ${JSON.stringify(o)}`);
   return o.columns.map((c) => [c.name, c.type]);
}

describe("readStoredEntries", () => {
   it("reads each storage= entry's columns from its destination, keyed as given", async () => {
      await writeLake(
         "lake",
         "CREATE OR REPLACE TABLE {t}.orders AS SELECT 1::INTEGER AS id, 'a'::VARCHAR AS cat, 2.5::DOUBLE AS amt",
      );
      const read = await readStoredEntries(site, {
         k1: entry("orders", "lake"),
      });
      expect([...read.keys()]).toEqual(["k1"]);
      expect(columnsOf(read.get("k1"))).toEqual([
         ["id", "BIGINT"],
         ["cat", "VARCHAR"],
         ["amt", "DOUBLE"],
      ]);
   });

   it("reads the catalog as it is now, on a fresh session per read", async () => {
      await writeLake(
         "lake",
         "CREATE OR REPLACE TABLE {t}.grows AS SELECT 1 AS a",
      );
      const first = await readStoredEntries(site, {
         g: entry("grows", "lake"),
      });
      await writeLake("lake", "ALTER TABLE {t}.grows ADD COLUMN b VARCHAR");
      const second = await readStoredEntries(site, {
         g: entry("grows", "lake"),
      });
      expect(columnsOf(first.get("g")).map(([n]) => n)).toEqual(["a"]);
      expect(columnsOf(second.get("g")).map(([n]) => n)).toEqual(["a", "b"]);
   });

   it("reads on a session attached read-only and confined to the destination, writing nothing", async () => {
      await writeLake(
         "lake",
         "CREATE OR REPLACE TABLE {t}.watched AS SELECT 1::INTEGER AS a",
      );
      const statements: string[] = [];
      const original = lockdown.lockDownDuckDBSession;
      const spy = spyOn(lockdown, "lockDownDuckDBSession").mockImplementation(
         async (session, options) => {
            await original(session, options);
            const runSQL = session.runSQL.bind(session);
            session.runSQL = ((sql: string, ...rest: unknown[]) => {
               statements.push(sql);
               return (runSQL as (...args: unknown[]) => unknown)(sql, ...rest);
            }) as typeof session.runSQL;
         },
      );
      try {
         const read = await readStoredEntries(site, {
            w: entry("watched", "lake"),
         });
         expect(columnsOf(read.get("w"))).toEqual([["a", "BIGINT"]]);
      } finally {
         spy.mockRestore();
      }
      // Confined before the read, and every statement after it only looks.
      expect(statements.length).toBeGreaterThan(0);
      for (const sql of statements) {
         expect(sql).not.toMatch(
            /\b(CREATE|INSERT|UPDATE|DELETE|DROP|ALTER|COPY|ATTACH)\b/i,
         );
      }
      // The table is unchanged and the file still opens read-write: the
      // read took no lock it kept.
      await writeLake("lake", "INSERT INTO {t}.watched VALUES (2)");
   });

   it("reads no entry that names no destination", async () => {
      const read = await readStoredEntries(site, {
         db: entry("orders"),
         st: entry("orders", "lake"),
      });
      expect([...read.keys()]).toEqual(["st"]);
   });

   it("leaves a table its destination does not hold unread, never judged", async () => {
      const read = await readStoredEntries(site, {
         gone: entry("no_such_table", "lake"),
         here: entry("orders", "lake"),
      });
      const gone = read.get("gone");
      expect(gone && "unread" in gone).toBe(true);
      expect(columnsOf(read.get("here")).length).toBe(3);
   });

   it("leaves every entry of a destination that does not open unread as connection_failed, and reads the others", async () => {
      const read = await readStoredEntries(site, {
         a: entry("orders", "pg"),
         b: entry("other", "pg"),
         c: entry("orders", "lake"),
         d: entry("orders", "missing"),
      });
      for (const key of ["a", "b", "d"]) {
         expect(read.get(key)).toMatchObject({ unread: "connection_failed" });
         expect(
            (read.get(key) as { detail?: string }).detail?.length,
         ).toBeGreaterThan(0);
      }
      expect(columnsOf(read.get("c")).length).toBe(3);
   });
});

describe("one destination's tables are read on one snapshot", () => {
   /** Every statement the read's sessions send, in order. */
   async function statementsOf(fn: () => Promise<unknown>): Promise<string[]> {
      const statements: string[] = [];
      const original = lockdown.lockDownDuckDBSession;
      const spy = spyOn(lockdown, "lockDownDuckDBSession").mockImplementation(
         async (session, options) => {
            await original(session, options);
            const runSQL = session.runSQL.bind(session);
            session.runSQL = ((sql: string, ...rest: unknown[]) => {
               statements.push(sql);
               return (runSQL as (...args: unknown[]) => unknown)(sql, ...rest);
            }) as typeof session.runSQL;
         },
      );
      try {
         await fn();
      } finally {
         spy.mockRestore();
      }
      return statements;
   }

   it("inside one read-only transaction, committed after the last read", async () => {
      await writeLake(
         "lake",
         "CREATE OR REPLACE TABLE {t}.one AS SELECT 1 AS a; CREATE OR REPLACE TABLE {t}.two AS SELECT 'x' AS b",
      );
      const statements = await statementsOf(() =>
         readStoredEntries(site, {
            one: entry("one", "lake"),
            two: entry("two", "lake"),
         }),
      );
      expect(statements[0]).toBe("BEGIN TRANSACTION READ ONLY");
      expect(statements.at(-1)).toBe("COMMIT");
      expect(statements.filter((s) => /^BEGIN/.test(s))).toHaveLength(1);
      expect(statements.filter((s) => /^DESCRIBE/.test(s))).toHaveLength(2);
   });

   it("a read that fails rolls back and pins another snapshot, so the reads after it run", async () => {
      await writeLake(
         "lake",
         "CREATE OR REPLACE TABLE {t}.after AS SELECT 1 AS a",
      );
      let read: Map<string, ObservedColumns> | undefined;
      const statements = await statementsOf(async () => {
         read = await readStoredEntries(site, {
            gone: entry("no_such_table", "lake"),
            after: entry("after", "lake"),
         });
      });
      expect(read!.get("gone")).toMatchObject({
         unread: "catalog_query_failed",
      });
      expect(columnsOf(read!.get("after"))).toEqual([["a", "BIGINT"]]);
      expect(statements.filter((s) => s === "ROLLBACK")).toHaveLength(1);
      expect(statements.filter((s) => /^BEGIN/.test(s))).toHaveLength(2);
   });

   it("past its overall bound, leaves every table not yet read unread (timed_out), and sends no read", async () => {
      await writeLake(
         "lake",
         "CREATE OR REPLACE TABLE {t}.late AS SELECT 1 AS a",
      );
      let read: Map<string, ObservedColumns> | undefined;
      const statements = await statementsOf(async () => {
         read = await readStoredEntries(
            site,
            { late: entry("late", "lake") },
            { budgetMs: 0 },
         );
      });
      expect(read!.get("late")).toMatchObject({ unread: "timed_out" });
      expect(statements.filter((s) => /^DESCRIBE/.test(s))).toHaveLength(0);
   });
});

describe("a DuckLake destination", () => {
   const lakeDir = join(environmentPath, "ducklake");
   const catalog = join(lakeDir, "catalog.ducklake");
   const dl: StoredTableSite = {
      getStorageDestination: (name) => {
         if (name !== "dl") throw new Error(`no destination ${name}`);
         return {
            name: "dl",
            type: "ducklake",
            ducklakeConnection: {
               catalog: {
                  postgresConnection: {
                     host: "catalog.invalid",
                     port: 5432,
                     databaseName: "catalog",
                     userName: "u",
                     password: "p",
                  },
               },
            },
         } as ApiConnection;
      },
      getEnvironmentPath: () => environmentPath,
   };

   /** A session with the file catalog attached as `alias`, as a build's would be. */
   async function onLake<T>(
      alias: string,
      readOnly: boolean,
      fn: (session: IsolatedSessionConnection) => Promise<T>,
   ): Promise<T> {
      const { session, dispose } = createIsolatedBuildSession("dl");
      try {
         await attachFileLake(session, alias, readOnly);
         return await fn(session);
      } finally {
         await dispose();
      }
   }

   async function attachFileLake(
      session: { runSQL(sql: string): Promise<unknown> },
      alias: string,
      readOnly: boolean,
   ): Promise<void> {
      await session.runSQL("LOAD ducklake");
      await session.runSQL(
         `ATTACH 'ducklake:${catalog}' AS ${alias} (DATA_PATH '${join(lakeDir, "data")}/'${readOnly ? ", READ_ONLY" : ""})`,
      );
   }

   /** Every type a DuckLake table holds, nested ones included. */
   const TYPES = [
      "BOOLEAN",
      "TINYINT",
      "SMALLINT",
      "INTEGER",
      "BIGINT",
      "HUGEINT",
      "UBIGINT",
      "UHUGEINT",
      "FLOAT",
      "DOUBLE",
      "DECIMAL(4,1)",
      "DECIMAL(18,3)",
      "DECIMAL(38,0)",
      "VARCHAR",
      "BLOB",
      "DATE",
      "TIME",
      "TIMETZ",
      "TIMESTAMP",
      "TIMESTAMPTZ",
      "TIMESTAMP_S",
      "TIMESTAMP_MS",
      "TIMESTAMP_NS",
      "INTERVAL",
      "UUID",
      "JSON",
      "INTEGER[]",
      "VARCHAR[][]",
      'STRUCT(a INTEGER, "b c" VARCHAR[])',
      "STRUCT(x STRUCT(y DECIMAL(10,2)), z TIMESTAMPTZ[])",
      "MAP(VARCHAR, INTEGER)",
      "MAP(VARCHAR, STRUCT(k DOUBLE))",
   ];

   let attachSpy: { mockRestore(): void } | undefined;
   beforeAll(async () => {
      mkdirSync(join(lakeDir, "data"), { recursive: true });
      await onLake("w", false, async (s) => {
         await s.runSQL(
            `CREATE TABLE w.wide (${TYPES.map((t, i) => `c${i} ${t}`).join(", ")})`,
         );
         await s.runSQL("CREATE TABLE w.narrow AS SELECT 'x' AS s, 1 AS n");
      });
      attachSpy = spyOn(
         connection,
         "attachDuckLakeReadOnlyIfPresent",
      ).mockImplementation(async (session, alias) => {
         await attachFileLake(session as never, alias, true);
         return true;
      });
   });
   afterAll(() => attachSpy?.mockRestore());

   it("refuses a collation in any table it stores, so none is read from a definition", async () => {
      await onLake("w", false, async (s) => {
         await expect(
            s.runSQL("CREATE TABLE w.collated (s VARCHAR COLLATE nocase)"),
         ).rejects.toThrow("Collations are not supported in DuckLake storage");
         await expect(
            s.runSQL(
               "CREATE TABLE w.collated AS SELECT 'a' COLLATE nocase AS s",
            ),
         ).rejects.toThrow("Collations are not supported in DuckLake storage");
      });
   });

   it("reads every column and collation as a build's contract capture reads it, every type", async () => {
      const read = await readStoredEntries(dl, {
         wide: entry("wide", "dl"),
         narrow: entry("narrow", "dl"),
      });
      for (const table of ["wide", "narrow"]) {
         // What a build's contract records (column_contract_capture.ts),
         // and what the bind read before it pinned a snapshot: its own
         // DESCRIBE, and the collations from the table's definition.
         const captured = await onLake("dl", true, (s) =>
            readOneTable(s, `dl.${table}`, true),
         );
         const bound = read.get(table)!;
         expect("unread" in bound).toBe(false);
         expect("unread" in captured.columns).toBe(false);
         if ("unread" in bound || "unread" in captured.columns) continue;
         expect(bound.columns).toEqual(captured.columns.columns);
         expect(bound.collations).toEqual(captured.collations);
      }
      const wide = read.get("wide") as { columns: { nativeType?: string }[] };
      expect(wide.columns.map((c) => c.nativeType)).toEqual(
         TYPES.map((t) =>
            t
               .replace("TIMETZ", "TIME WITH TIME ZONE")
               .replaceAll("TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE"),
         ),
      );
   });

   it("reads no table definition (duckdb_tables), which would fetch every table's statistics", async () => {
      const statements: string[] = [];
      const original = lockdown.lockDownDuckDBSession;
      const spy = spyOn(lockdown, "lockDownDuckDBSession").mockImplementation(
         async (session, options) => {
            await original(session, options);
            const runSQL = session.runSQL.bind(session);
            session.runSQL = ((sql: string, ...rest: unknown[]) => {
               statements.push(sql);
               return (runSQL as (...args: unknown[]) => unknown)(sql, ...rest);
            }) as typeof session.runSQL;
         },
      );
      try {
         await readStoredEntries(dl, { narrow: entry("narrow", "dl") });
      } finally {
         spy.mockRestore();
      }
      expect(statements.join("\n")).not.toContain("duckdb_tables");
      expect(statements).toEqual([
         "BEGIN TRANSACTION READ ONLY",
         'DESCRIBE "dl"."narrow"',
         "SELECT current_setting('default_collation') AS dc",
         "COMMIT",
      ]);
   });
});

describe("a read that outlives its bound", () => {
   /**
    * Run `fn` with each statement the read's session sends passed through
    * `around`, which may delay it or send another in its place.
    */
   async function withStatements(
      around: (
         sql: string,
         run: (sql: string) => Promise<unknown>,
      ) => Promise<unknown>,
      fn: () => Promise<unknown>,
   ): Promise<void> {
      const original = lockdown.lockDownDuckDBSession;
      const spy = spyOn(lockdown, "lockDownDuckDBSession").mockImplementation(
         async (session, options) => {
            await original(session, options);
            const runSQL = session.runSQL.bind(session) as (
               sql: string,
            ) => Promise<unknown>;
            session.runSQL = ((sql: string) =>
               around(sql, runSQL)) as typeof session.runSQL;
         },
      );
      try {
         await fn();
      } finally {
         spy.mockRestore();
      }
   }
   const sleep = (ms: number) =>
      new Promise((resolve) => setTimeout(resolve, ms));

   it("returns by its overall bound though a statement hangs, and leaves the tables timed_out", async () => {
      await writeLake(
         "lake",
         "CREATE OR REPLACE TABLE {t}.slow AS SELECT 1 AS a",
      );
      let read: Map<string, ObservedColumns> | undefined;
      let ms = 0;
      // One statement at a time, as the session's gate runs them: a
      // statement sent behind the hung DESCRIBE (a COMMIT, a ROLLBACK)
      // waits for it, and an interrupt does not stop it.
      let gate: Promise<unknown> = Promise.resolve();
      await withStatements(
         (sql, run) => {
            const turn = gate.then(async () => {
               if (/^DESCRIBE/.test(sql)) await sleep(4_000);
               return run(sql);
            });
            gate = turn.catch(() => undefined);
            return turn;
         },
         async () => {
            const start = Date.now();
            read = await readStoredEntries(
               site,
               { slow: entry("slow", "lake") },
               { budgetMs: 500 },
            );
            ms = Date.now() - start;
         },
      );
      expect(read!.get("slow")).toMatchObject({ unread: "timed_out" });
      expect(ms).toBeLessThan(1_500);
   }, 20_000);

   it("a statement that times out and fails later does not fail the reads after it", async () => {
      await writeLake(
         "lake",
         "CREATE OR REPLACE TABLE {t}.first AS SELECT 1 AS a; CREATE OR REPLACE TABLE {t}.second AS SELECT 'x' AS b",
      );
      let read: Map<string, ObservedColumns> | undefined;
      // One statement at a time, as the session's gate runs them: the read
      // of `second` is sent while the timed-out one still holds the session.
      let gate: Promise<unknown> = Promise.resolve();
      await withStatements(
         (sql, run) => {
            const turn = gate.then(async () => {
               if (sql.includes('"first"')) {
                  // Outlives its bound, then fails in a way that ends the
                  // transaction it was sent in.
                  await sleep(300);
                  return run("SELECT CAST('not a number' AS INTEGER)");
               }
               return run(sql);
            });
            gate = turn.catch(() => undefined);
            return turn;
         },
         async () => {
            read = await readStoredEntries(
               site,
               {
                  first: entry("first", "lake"),
                  second: entry("second", "lake"),
               },
               { statementTimeoutMs: 100 },
            );
         },
      );
      expect(read!.get("first")).toMatchObject({ unread: "timed_out" });
      expect(columnsOf(read!.get("second"))).toEqual([["b", "VARCHAR"]]);
   }, 20_000);
});

describe("a destination whose catalog stalls", () => {
   it("opens one session for it, not one per bind, until the stalled read ends", async () => {
      await writeLake(
         "lake",
         "CREATE OR REPLACE TABLE {t}.stalled AS SELECT 1 AS a",
      );
      let release!: () => void;
      const stall = new Promise<void>((resolve) => {
         release = resolve;
      });
      let sessions = 0;
      let stalledReads = 0;
      const original = lockdown.lockDownDuckDBSession;
      const spy = spyOn(lockdown, "lockDownDuckDBSession").mockImplementation(
         async (session, options) => {
            await original(session, options);
            sessions++;
            const runSQL = session.runSQL.bind(session) as (
               sql: string,
            ) => Promise<unknown>;
            // A catalog read blocked in Postgres: an interrupt does not
            // stop it, and it holds the session until the catalog answers.
            let gate: Promise<unknown> = Promise.resolve();
            session.runSQL = ((sql: string) => {
               const turn = gate.then(async () => {
                  if (/^DESCRIBE/.test(sql)) {
                     stalledReads++;
                     await stall;
                  }
                  return runSQL(sql);
               });
               gate = turn.catch(() => undefined);
               return turn;
            }) as typeof session.runSQL;
         },
      );
      try {
         for (let bind = 0; bind < 3; bind++) {
            const read = await readStoredEntries(
               site,
               { s: entry("stalled", "lake") },
               { budgetMs: STALL_BUDGET_MS },
            );
            expect(read.get("s")).toMatchObject({ unread: "timed_out" });
         }
         // The first bind's session reached the stalled statement, and no
         // bind after it opened one.
         expect(stalledReads).toBe(1);
         expect(sessions).toBe(1);
         // The catalog answers: the stalled read ends, its session closes,
         // and the next bind opens a session and reads.
         release();
         const deadline = Date.now() + 10_000;
         let read = await readStoredEntries(site, {
            s: entry("stalled", "lake"),
         });
         while ("unread" in read.get("s")! && Date.now() < deadline) {
            await new Promise((resolve) => setTimeout(resolve, 50));
            read = await readStoredEntries(site, {
               s: entry("stalled", "lake"),
            });
         }
         expect(columnsOf(read.get("s"))).toEqual([["a", "BIGINT"]]);
         expect(sessions).toBe(2);
      } finally {
         release();
         spy.mockRestore();
      }
   }, 30_000);
});

describe("a destination still closing after a stalled read", () => {
   it("warns when its read is abandoned, logs each bind it skips, and warns again while still held", async () => {
      await writeLake(
         "lake",
         "CREATE OR REPLACE TABLE {t}.held AS SELECT 1 AS a",
      );
      let release!: () => void;
      const stall = new Promise<void>((resolve) => {
         release = resolve;
      });
      const original = lockdown.lockDownDuckDBSession;
      const spy = spyOn(lockdown, "lockDownDuckDBSession").mockImplementation(
         async (session, options) => {
            await original(session, options);
            const runSQL = session.runSQL.bind(session) as (
               sql: string,
            ) => Promise<unknown>;
            let gate: Promise<unknown> = Promise.resolve();
            session.runSQL = ((sql: string) => {
               const turn = gate.then(async () => {
                  if (/^DESCRIBE/.test(sql)) await stall;
                  return runSQL(sql);
               });
               gate = turn.catch(() => undefined);
               return turn;
            }) as typeof session.runSQL;
         },
      );
      const warns = spyOn(logger, "warn");
      const infos = spyOn(logger, "info");
      const said = (s: { mock: { calls: unknown[][] } }, text: string) =>
         s.mock.calls.filter((c) => String(c[0]).includes(text));
      try {
         const bounds = {
            budgetMs: STALL_BUDGET_MS,
            stillClosingWarnMs: 300,
         };
         await readStoredEntries(site, { h: entry("held", "lake") }, bounds);
         const abandoned = said(warns, "still running");
         expect(abandoned).toHaveLength(1);
         expect(abandoned[0][1]).toEqual({ destinationName: "lake" });
         await readStoredEntries(site, { h: entry("held", "lake") }, bounds);
         const skipped = said(infos, "still waiting on its catalog");
         expect(skipped).toHaveLength(1);
         expect(skipped[0][1]).toMatchObject({
            destinationName: "lake",
            tableCount: 1,
         });
         await until(() => said(warns, "is still waiting").length > 0, 10_000);
         const still = said(warns, "is still waiting");
         expect(still).toHaveLength(1);
         expect(still[0][1]).toMatchObject({ destinationName: "lake" });
         // Never the destination's configuration.
         for (const call of [...warns.mock.calls, ...infos.mock.calls]) {
            expect(JSON.stringify(call)).not.toContain("ducklakeConnection");
         }
      } finally {
         release();
         spy.mockRestore();
         warns.mockRestore();
         infos.mockRestore();
      }
   }, 30_000);
});
