// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every session on a storage destination is confined to that destination by
 * default (duckdb_lockdown.ts): external access off, so its work reads and
 * writes only the destination's own paths. A caller that must set up more
 * first (a build that federates its source) opts out and locks it itself.
 * Listing a destination's tables and the DuckLake file cleanup lock their own
 * sessions, after the attach and before their work.
 */

import { afterAll, afterEach, describe, expect, it, spyOn } from "bun:test";
import {
   existsSync,
   mkdirSync,
   mkdtempSync,
   rmSync,
   writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { DuckDBConnection } from "@malloydata/db-duckdb";
import type { components } from "../../../api";
import * as connection from "../../connection";
import { storageDestinationRoot } from "../../connection_config";
import * as lockdown from "../../duckdb_lockdown";
import {
   createIsolatedBuildSession,
   createLocalDataPaths,
   withDestinationSession,
} from "./materialization_build_session";
import {
   cleanupStorageFiles,
   dropStorageTable,
   expireGenerationSnapshots,
   listStorageTables,
} from "./storage_admin";
import { tagCommitSql } from "../domain/extract_snapshots";

type ApiConnection = components["schemas"]["Connection"];

const environmentPath = mkdtempSync(join(tmpdir(), "dest-lockdown-"));
const outsideDir = mkdtempSync(join(tmpdir(), "outside-"));
afterAll(() => {
   rmSync(environmentPath, { recursive: true, force: true });
   rmSync(outsideDir, { recursive: true, force: true });
});

const destination = {
   destinationName: "lake",
   destinationConnection: { name: "lake", type: "duckdb" } as never,
   environmentPath,
};

async function externalAccess(session: DuckDBConnection): Promise<unknown> {
   const result = (await session.runSQL(
      "SELECT current_setting('enable_external_access') AS on",
   )) as unknown as { rows: { on: unknown }[] };
   return result.rows[0]?.on;
}

/**
 * Watch the sessions `lockDownDuckDBSession` confines: each lock's external
 * access just after it, and every statement its session runs from then on.
 */
function watchLocks(): {
   locks: { externalAccess: unknown }[];
   afterLock: string[];
   restore(): void;
} {
   const locks: { externalAccess: unknown }[] = [];
   const afterLock: string[] = [];
   const original = lockdown.lockDownDuckDBSession;
   const spy = spyOn(lockdown, "lockDownDuckDBSession").mockImplementation(
      async (session, options) => {
         await original(session, options);
         locks.push({ externalAccess: await externalAccess(session) });
         const runSQL = session.runSQL.bind(session);
         session.runSQL = ((sql: string, ...rest: unknown[]) => {
            afterLock.push(sql);
            return (runSQL as (...args: unknown[]) => unknown)(sql, ...rest);
         }) as typeof session.runSQL;
      },
   );
   return { locks, afterLock, restore: () => spy.mockRestore() };
}

describe("a destination session", () => {
   it("is confined to its destination before its work runs", async () => {
      expect(
         await withDestinationSession(
            destination,
            { purpose: "view" },
            externalAccess,
         ),
      ).toBe(false);
   });

   it("reads no file outside its destination", async () => {
      const outside = join(outsideDir, "t.csv");
      writeFileSync(outside, "a\n1\n");
      const read = withDestinationSession(
         destination,
         { purpose: "view" },
         (session) => session.runSQL(`SELECT * FROM read_csv('${outside}')`),
      );
      await expect(read).rejects.toThrow(
         /Permission Error: .*disabled by configuration/,
      );
   });

   it("is left to its caller to confine, when the caller says so", async () => {
      expect(
         await withDestinationSession(
            destination,
            { purpose: "view", lockdown: "caller" },
            externalAccess,
         ),
      ).toBe(true);
   });
});

describe("listing a destination's tables", () => {
   let watch: ReturnType<typeof watchLocks> | undefined;
   afterEach(() => watch?.restore());

   it("is confined to the destination before it lists", async () => {
      // A plain DuckDB destination with one table, so the listing attaches.
      const root = storageDestinationRoot(environmentPath);
      mkdirSync(root, { recursive: true });
      const { session: seed, dispose } = createIsolatedBuildSession("seed");
      try {
         await seed.runSQL(`ATTACH '${join(root, "listed.duckdb")}' AS listed`);
         await seed.runSQL("CREATE TABLE listed.main.t AS SELECT 1 AS a");
         await seed.runSQL("DETACH listed");
      } finally {
         await dispose();
      }

      watch = watchLocks();
      const tables = await listStorageTables({
         destinationName: "listed",
         destinationConnection: { name: "listed", type: "duckdb" },
         schemaName: "main",
         environmentPath,
      });
      expect(tables).toEqual(["t"]);
      expect(watch.locks).toEqual([{ externalAccess: false }]);
      expect(
         watch.afterLock.some((sql) => sql.includes("duckdb_tables()")),
      ).toBe(true);
   });
});

describe("the DuckLake file cleanup", () => {
   let watch: ReturnType<typeof watchLocks> | undefined;
   let attach: { mockRestore(): void } | undefined;
   afterEach(() => {
      watch?.restore();
      attach?.mockRestore();
   });

   it("is confined to the catalog before it expires or deletes anything", async () => {
      // A file catalog in place of the Postgres one the real attach needs.
      const lakeDir = join(environmentPath, "cleanup");
      mkdirSync(join(lakeDir, "data"), { recursive: true });
      attach = spyOn(connection, "attachDuckLakeReadWrite").mockImplementation(
         async (session, alias) => {
            await session.runSQL("INSTALL ducklake");
            await session.runSQL("LOAD ducklake");
            await session.runSQL(
               `ATTACH 'ducklake:${join(lakeDir, "lake.ducklake")}' AS "${alias}" ` +
                  `(DATA_PATH '${join(lakeDir, "data")}/')`,
            );
            lockdown.allowForLockdown(session, join(lakeDir, "data"));
         },
      );

      watch = watchLocks();
      const now = new Date();
      await cleanupStorageFiles({
         destinationName: "lake",
         destinationConnection: {
            name: "lake",
            type: "ducklake",
            ducklakeConnection: {
               catalog: {
                  postgresConnection: {
                     host: "h",
                     databaseName: "d",
                     userName: "u",
                  },
               },
            },
         } as ApiConnection,
         snapshotsOlderThan: now,
         filesOlderThan: now,
      });
      expect(watch.locks).toEqual([{ externalAccess: false }]);
      // The snapshots are read, and the files cleaned, after the lockdown.
      expect(
         watch.afterLock.some((sql) => sql.includes("ducklake_snapshots(")),
      ).toBe(true);
      const calls = watch.afterLock.filter((sql) => sql.startsWith("CALL"));
      expect(calls.at(-1)).toContain("ducklake_cleanup_old_files");
      // Expiry, when there is any, names an explicit version list.
      for (const call of calls.slice(0, -1)) {
         expect(call).toContain("ducklake_expire_snapshots");
         expect(call).toContain("versions =>");
      }
   });

   it("never expires an extract generation's snapshot, and expires the rest it is asked to", async () => {
      const lakeDir = join(environmentPath, "cleanup-extracts");
      mkdirSync(join(lakeDir, "data"), { recursive: true });
      const catalog = `ATTACH 'ducklake:${join(lakeDir, "lake.ducklake")}' AS seedlake (DATA_PATH '${join(lakeDir, "data")}/')`;
      const { DuckDBConnection: Session } = await import(
         "@malloydata/db-duckdb"
      );
      const open = async () => {
         const s = new Session("cleanup_seed", ":memory:");
         await s.runSQL("INSTALL ducklake");
         await s.runSQL("LOAD ducklake");
         await s.runSQL(catalog);
         return s;
      };
      const seed = await open();
      const address = "orders__x0123456789abcdef";
      await seed.runSQL("CREATE TABLE seedlake.main.plain AS SELECT 1 AS a");
      await seed.runSQL("INSERT INTO seedlake.main.plain VALUES (2)");
      await seed.runSQL("BEGIN TRANSACTION");
      await seed.runSQL(
         `CREATE TABLE seedlake.main.${address}__g1 AS SELECT 1 AS id`,
      );
      await seed.runSQL(tagCommitSql("seedlake", address, 1));
      await seed.runSQL("COMMIT");
      await seed.runSQL("INSERT INTO seedlake.main.plain VALUES (3)");
      const [{ snapshot_id: tagged }] = (
         await seed.runSQL(
            "SELECT snapshot_id FROM seedlake.snapshots() WHERE commit_extra_info IS NOT NULL",
         )
      ).rows as { snapshot_id: number }[];
      await seed.runSQL("DETACH seedlake");
      await seed.close();
      attach = spyOn(connection, "attachDuckLakeReadWrite").mockImplementation(
         async (session, alias) => {
            await session.runSQL("INSTALL ducklake");
            await session.runSQL("LOAD ducklake");
            await session.runSQL(
               `ATTACH 'ducklake:${join(lakeDir, "lake.ducklake")}' AS "${alias}" ` +
                  `(DATA_PATH '${join(lakeDir, "data")}/')`,
            );
            lockdown.allowForLockdown(session, join(lakeDir, "data"));
         },
      );
      const later = new Date(Date.now() + 3_600_000);
      const result = await cleanupStorageFiles({
         destinationName: "lake",
         destinationConnection: {
            name: "lake",
            type: "ducklake",
            ducklakeConnection: {
               catalog: {
                  postgresConnection: {
                     host: "h",
                     databaseName: "d",
                     userName: "u",
                  },
               },
            },
         } as ApiConnection,
         snapshotsOlderThan: later,
         filesOlderThan: later,
      });
      expect(result.expiredSnapshots).toBeGreaterThan(0);
      const check = await open();
      try {
         const left = (
            (
               await check.runSQL(
                  "SELECT snapshot_id FROM seedlake.snapshots() ORDER BY 1",
               )
            ).rows as { snapshot_id: number }[]
         ).map((r) => Number(r.snapshot_id));
         // The generation's snapshot and the head are all that is left.
         expect(left).toEqual([Number(tagged), Math.max(...left)]);
         const rows = (
            await check.runSQL(
               `SELECT count(*) AS n FROM seedlake.main.${address}__g1 AT (VERSION => ${Number(tagged)})`,
            )
         ).rows as { n: number }[];
         expect(Number(rows[0].n)).toBe(1);
      } finally {
         await check.runSQL("DETACH seedlake");
         await check.close();
      }
   });

   it("expires only the dropped generations' snapshots it names, sparing those kept and the head", async () => {
      const lakeDir = join(environmentPath, "expire-generations");
      mkdirSync(join(lakeDir, "data"), { recursive: true });
      const catalog = `ATTACH 'ducklake:${join(lakeDir, "lake.ducklake")}' AS genlake (DATA_PATH '${join(lakeDir, "data")}/')`;
      const { DuckDBConnection: Session } = await import(
         "@malloydata/db-duckdb"
      );
      const open = async () => {
         const s = new Session("expire_seed", ":memory:");
         await s.runSQL("INSTALL ducklake");
         await s.runSQL("LOAD ducklake");
         await s.runSQL(catalog);
         return s;
      };
      const seed = await open();
      const snapshots: number[] = [];
      for (const [address, generation] of [
         ["a__x0123456789abcdef", 1],
         ["b__x0123456789abcdef", 1],
         ["c__x0123456789abcdef", 1],
      ] as const) {
         await seed.runSQL("BEGIN TRANSACTION");
         await seed.runSQL(
            `CREATE TABLE genlake.main.${address}__g${generation} AS SELECT 1 AS id`,
         );
         await seed.runSQL(tagCommitSql("genlake", address, generation));
         await seed.runSQL("COMMIT");
         const rows = (
            await seed.runSQL(
               "SELECT max(snapshot_id)::BIGINT AS s FROM genlake.snapshots()",
            )
         ).rows as { s: number }[];
         snapshots.push(Number(rows[0].s));
      }
      await seed.runSQL("DETACH genlake");
      await seed.close();
      attach = spyOn(connection, "attachDuckLakeReadWrite").mockImplementation(
         async (session, alias) => {
            await session.runSQL("INSTALL ducklake");
            await session.runSQL("LOAD ducklake");
            await session.runSQL(
               `ATTACH 'ducklake:${join(lakeDir, "lake.ducklake")}' AS "${alias}" ` +
                  `(DATA_PATH '${join(lakeDir, "data")}/')`,
            );
            lockdown.allowForLockdown(session, join(lakeDir, "data"));
         },
      );
      const [dropped, kept, head] = snapshots;
      // a's generation was dropped; b's is named by another run; c's is
      // the catalog's head, which DuckLake keeps.
      const expired = await expireGenerationSnapshots({
         destinationName: "genlake",
         destinationConnection: {
            name: "genlake",
            type: "ducklake",
            ducklakeConnection: {
               catalog: {
                  postgresConnection: {
                     host: "h",
                     databaseName: "d",
                     userName: "u",
                  },
               },
            },
         } as ApiConnection,
         snapshots: [dropped, kept, head],
         keep: new Set([kept]),
      });
      expect(expired).toBe(1);
      const check = await open();
      try {
         const left = (
            (
               await check.runSQL(
                  "SELECT snapshot_id FROM genlake.snapshots() ORDER BY 1",
               )
            ).rows as { snapshot_id: number }[]
         ).map((r) => Number(r.snapshot_id));
         expect(left).not.toContain(dropped);
         expect(left).toContain(kept);
         expect(left).toContain(head);
      } finally {
         await check.runSQL("DETACH genlake");
         await check.close();
      }
   });
});

describe("a destination's local data path", () => {
   let attach: { mockRestore(): void } | undefined;
   afterEach(() => attach?.mockRestore());

   const lake = {
      name: "lake",
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: { host: "h", databaseName: "d", userName: "u" },
         },
      },
   } as ApiConnection;

   /**
    * A file catalog in place of the Postgres one, whose attach records
    * `recorded` as its data path, as the real attach records the catalog's.
    */
   function fileCatalog(name: string, recorded: string): void {
      const lakeDir = join(environmentPath, name);
      mkdirSync(join(lakeDir, "data"), { recursive: true });
      attach?.mockRestore();
      attach = spyOn(connection, "attachDuckLakeReadWrite").mockImplementation(
         async (session, alias) => {
            await session.runSQL("INSTALL ducklake");
            await session.runSQL("LOAD ducklake");
            await session.runSQL(
               `ATTACH 'ducklake:${join(lakeDir, "lake.ducklake")}' AS "${alias}" ` +
                  `(DATA_PATH '${join(lakeDir, "data")}/')`,
            );
            lockdown.allowForLockdown(session, recorded);
         },
      );
   }

   const lakeDestination = {
      destinationName: "lake",
      destinationConnection: lake,
      environmentPath,
   };

   it("is created for a build, which writes table files there", async () => {
      const recorded = join(environmentPath, "fresh-build", "recorded");
      fileCatalog("fresh-build", recorded);
      await withDestinationSession(
         lakeDestination,
         { purpose: "build", build: true },
         async () => undefined,
      );
      expect(existsSync(recorded)).toBe(true);
   });

   it("is not created for a key check or a table mark, which write no file", async () => {
      const recorded = join(environmentPath, "fresh-view", "recorded");
      fileCatalog("fresh-view", recorded);
      await withDestinationSession(
         lakeDestination,
         { purpose: "view" },
         async () => undefined,
      );
      expect(existsSync(recorded)).toBe(false);
   });

   it("is not created by the file cleanup, which only deletes", async () => {
      const recorded = join(environmentPath, "fresh-cleanup", "recorded");
      fileCatalog("fresh-cleanup", recorded);
      const now = new Date();
      await cleanupStorageFiles({
         destinationName: "lake",
         destinationConnection: lake,
         snapshotsOlderThan: now,
         filesOlderThan: now,
      });
      expect(existsSync(recorded)).toBe(false);
   });

   it("that cannot be created on this host leaves a drop working", async () => {
      // Recorded under a regular file: no directory can be created there.
      const file = join(environmentPath, "not-a-directory");
      writeFileSync(file, "");
      fileCatalog("uncreatable-drop", join(file, "data"));
      await dropStorageTable({
         destinationName: "lake",
         destinationConnection: lake,
         physicalTableName: "gone",
         environmentPath,
      });
   });

   it("that cannot be created is skipped, not thrown, and the rest are created", async () => {
      const file = join(environmentPath, "also-not-a-directory");
      writeFileSync(file, "");
      const creatable = join(environmentPath, "creatable", "data");
      const { session, dispose } = createIsolatedBuildSession("paths");
      try {
         expect(() =>
            createLocalDataPaths(session, [
               join(file, "data"),
               creatable,
               "s3://bucket/prefix",
            ]),
         ).not.toThrow();
      } finally {
         await dispose();
      }
      expect(existsSync(creatable)).toBe(true);
   });
});

describe("a build session that reads another destination", () => {
   it("attaches it read-only beside its own: its tables read, never written", async () => {
      await withDestinationSession(
         destination,
         { purpose: "build", build: true },
         async (session) => {
            await session.runSQL(
               "CREATE OR REPLACE TABLE lake.main.parent_t AS SELECT 1 AS id",
            );
         },
      );
      const other = {
         destinationName: "other",
         destinationConnection: { name: "other", type: "duckdb" } as never,
         environmentPath,
      };
      await withDestinationSession(
         other,
         {
            purpose: "build",
            build: true,
            alsoRead: [
               {
                  destinationName: "lake",
                  destinationConnection: destination.destinationConnection,
               },
            ],
         },
         async (session) => {
            const read = (await session.runSQL(
               "SELECT count(*) AS n FROM lake.main.parent_t",
            )) as unknown as { rows: { n: unknown }[] };
            expect(Number(read.rows[0]?.n)).toBe(1);
            await session.runSQL(
               "CREATE TABLE other.main.ext_t AS SELECT id FROM lake.main.parent_t",
            );
            let refused = false;
            try {
               await session.runSQL(
                  "INSERT INTO lake.main.parent_t VALUES (2)",
               );
            } catch {
               refused = true;
            }
            expect(refused).toBe(true);
         },
      );
   });
});
