// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An ownership read that is refused or fails is not "no competing mark".
 * A reclaim's drop whose mark cannot be read leaves the table, and keeps it
 * owed: its run stays naming it, so a retry finds it and drops it once the
 * read answers. And a build's mark whose location read failed is not
 * written, so a mark that names the table's location is never replaced by
 * one that names none.
 */

import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { logger } from "../../../logger";
import type { Materialization } from "../../../storage/DatabaseInterface";
import type { ManifestEntry } from "../domain/types";
import { withWriteTargets } from "../domain/serving_line";
import {
   backupNameOf,
   runBackupNameOf,
   stagingNamesOf,
} from "./build_table_names";
import { Reclaimer } from "./reclaimer";
import { parseOwnedTableMark } from "./table_mark_sql";
import { databaseTableSite } from "./table_site";
import {
   markOwnedTable,
   markedElsewhere,
   ownedTableComment,
} from "./table_ownership";

const TABLE = "orders__p0123abcd";
const OWNER = "e1/pkg";
/** A name an author chose with `name=`. */
const NAMED = "orders_report";

let dir: string;
let duckdb: DuckDBConnection;
/** While set, every ownership probe (a read of duckdb_tables()) is refused. */
let refuseProbe: boolean;
/** While set, every ownership probe fails as one whose dataset is gone. */
let datasetGone: boolean;
/** Run once, right after the next ownership probe has read. */
let afterProbe: (() => Promise<void>) | undefined;
/** A credential a refusal's driver text may echo. */
const PASSWORD = "hunter2-connection-secret";
const CONNECTION_STRING = `postgres://admin:${PASSWORD}@db.internal:5432/app`;

/** The DuckDB connection, with its ownership probes refused while `refuseProbe`. */
const warehouse = new Proxy({} as DuckDBConnection, {
   get(_target, key) {
      if (key === "runSQL") {
         return (sql: string, options?: unknown) => {
            if (refuseProbe && sql.includes("duckdb_tables()")) {
               return Promise.reject(
                  Object.assign(
                     new Error(
                        `the session broker refused the read for ${CONNECTION_STRING}`,
                     ),
                     { code: "EBROKER" },
                  ),
               );
            }
            if (datasetGone && sql.includes("duckdb_tables()")) {
               return Promise.reject(
                  new Error("Not found: Dataset proj:analytics was not found"),
               );
            }
            if (afterProbe && sql.includes("duckdb_tables()")) {
               const then = afterProbe;
               afterProbe = undefined;
               return duckdb
                  .runSQL(sql, options as never)
                  .then(async (read) => {
                     await then();
                     return read;
                  });
            }
            return duckdb.runSQL(sql, options as never);
         };
      }
      const value = (duckdb as unknown as Record<string | symbol, unknown>)[
         key
      ];
      return typeof value === "function" ? value.bind(duckdb) : value;
   },
});

beforeEach(() => {
   dir = mkdtempSync(join(tmpdir(), "ownership-read-refused-"));
   duckdb = new DuckDBConnection("wh", join(dir, "db.duckdb"));
   refuseProbe = false;
   datasetGone = false;
   afterProbe = undefined;
});

afterEach(async () => {
   await duckdb.close();
   rmSync(dir, { recursive: true, force: true });
});

async function tables(): Promise<string[]> {
   const result = await duckdb.runSQL(
      "SELECT table_name FROM duckdb_tables() ORDER BY 1",
   );
   return result.rows.map((r) => String(r.table_name));
}

function run(physicalTableName = TABLE): Materialization {
   const entry: ManifestEntry = {
      sourceEntityId: "orders",
      physicalTableName,
      connectionName: "wh",
   } as ManifestEntry;
   return {
      id: "r1",
      environmentId: "env-1",
      packageName: "pkg",
      version: "1.0.0",
      status: "MANIFEST_FILE_READY",
      manifest: { entries: { orders: entry } },
      metadata: { mode: "auto", scope: "version" },
      mode: "auto",
      scope: "version",
      error: null,
      createdAt: new Date(),
      completedAt: new Date(),
   } as unknown as Materialization;
}

/** A run that failed as a whole, having recorded only that it would write the table. */
function failedRun(physicalTableName: string): Materialization {
   const { manifest, ...rest } = run(physicalTableName);
   return {
      ...rest,
      status: "FAILED",
      manifest: null,
      metadata: withWriteTargets(
         rest.metadata,
         Object.values(manifest!.entries!) as never,
      ),
   } as Materialization;
}

/** A reclaimer of archived version 1.0.0 of `pkg`, over `runs`. */
function reclaimerOver(runs: Map<string, Materialization>): Reclaimer {
   const environment = {
      getEnvironmentName: () => "e1",
      getLoadedPackages: () => [],
      getVersionService: () => ({
         withVersionLock: (_p: string, _v: string, fn: () => unknown) => fn(),
      }),
      versionBuildsSettled: async () => {},
      peekVersion: () => undefined,
      getMalloyConnection: async () => warehouse,
      getEnvironmentPath: () => dir,
      getApiConnection: () => ({ name: "wh", type: "duckdb" }),
   };
   const reclaimer: Reclaimer = new Reclaimer({
      repository: () =>
         ({
            getEnvironmentByName: async () => ({ id: "env-1" }),
            listMaterializations: async () => [...runs.values()],
            updateMaterialization: async (
               id: string,
               patch: Partial<Materialization>,
            ) => {
               runs.set(id, { ...runs.get(id)!, ...patch });
            },
            deleteMaterialization: async (id: string) => {
               runs.delete(id);
            },
            listVersionsByEnvironment: async () => [
               {
                  packageName: "pkg",
                  versionId: "1.0.0",
                  archived: true,
                  archivedAt: new Date(),
               },
            ],
            getVersion: async () => ({ archived: true }),
         }) as never,
      host: { getEnvironment: async () => environment } as never,
      lifecycle: {} as never,
      dropManifestEntries: (...args) => reclaimer.dropManifestEntries(...args),
      withRunLock: async (_e, _i, _p, _v, fn) => fn(),
      withTableLock: async (_i, _p, fn) => fn(),
   });
   return reclaimer;
}

describe("an ownership read that is refused", () => {
   it("is reported unread by markedElsewhere, not read as no competing mark", async () => {
      await duckdb.runSQL(`CREATE TABLE ${TABLE} AS SELECT 1 AS x`);
      refuseProbe = true;
      const read = await markedElsewhere(
         databaseTableSite(warehouse),
         TABLE,
         OWNER,
      );
      expect(read.markedBy).toBeUndefined();
      expect(read.unread).toBeDefined();
   });

   it("leaves a reclaim's table owed, and a retry drops it once the read answers", async () => {
      await duckdb.runSQL(`CREATE TABLE ${TABLE} AS SELECT 1 AS x`);
      const runs = new Map([["r1", run()]]);
      const reclaimer = reclaimerOver(runs);

      refuseProbe = true;
      await reclaimer.reclaimVersionTables("e1", "pkg", "1.0.0");
      // Not dropped, and still named by its run.
      expect(await tables()).toEqual([TABLE]);
      expect(
         Object.values(runs.get("r1")?.manifest?.entries ?? {}).map(
            (e) => e.physicalTableName,
         ),
      ).toEqual([TABLE]);

      // The read answers: the retry drops it, and the run goes.
      refuseProbe = false;
      await reclaimer.retryVetoedReclaims("e1", "pkg");
      expect(await tables()).toEqual([]);
      expect(runs.has("r1")).toBe(false);
   });

   it("writes no mark, so a mark naming the table's location is kept", async () => {
      await duckdb.runSQL(`CREATE TABLE ${TABLE} AS SELECT 1 AS x`);
      const site = databaseTableSite(warehouse);
      await markOwnedTable(site, TABLE, OWNER);
      const comment = async () =>
         String(
            (
               await duckdb.runSQL(
                  `SELECT comment FROM duckdb_tables() WHERE table_name = '${TABLE}'`,
               )
            ).rows[0]?.comment ?? "",
         );
      const before = parseOwnedTableMark(await comment());
      expect(before?.owner).toBe(OWNER);
      expect(before?.table).toBeDefined();

      refuseProbe = true;
      await markOwnedTable(site, TABLE, OWNER);
      refuseProbe = false;
      expect(parseOwnedTableMark(await comment())).toEqual(before);
   });

   it("logs the kept table with the error's code and its text masked", async () => {
      await duckdb.runSQL(`CREATE TABLE ${TABLE} AS SELECT 1 AS x`);
      const reclaimer = reclaimerOver(new Map([["r1", run()]]));
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         refuseProbe = true;
         await reclaimer.reclaimVersionTables("e1", "pkg", "1.0.0");
         const calls = warn.mock.calls as unknown as [string, unknown][];
         const line = calls.find(([message]) =>
            String(message).startsWith(
               "Keeping a table a reclaim would drop: its ownership could not be read",
            ),
         );
         expect(line).toBeDefined();
         const fields = (line?.[1] ?? {}) as Record<string, unknown>;
         expect(fields).toMatchObject({
            runId: "r1",
            physicalTableName: TABLE,
            code: "EBROKER",
         });
         expect(String(fields.error)).toContain("session broker refused");
         expect(String(fields.error)).not.toContain(PASSWORD);
      } finally {
         warn.mockRestore();
      }
   });
});

describe("a reclaim of the table at an author's name=", () => {
   const mark = (table = NAMED) =>
      markOwnedTable(databaseTableSite(warehouse), table, OWNER);
   const reclaim = async (recorded: Materialization) => {
      const runs = new Map([["r1", recorded]]);
      const reclaimer = reclaimerOver(runs);
      await reclaimer.reclaimVersionTables("e1", "pkg", "1.0.0");
      return { runs, reclaimer };
   };

   for (const [which, recorded] of [
      ["a committed run built", run(NAMED)],
      ["a failed run recorded", failedRun(NAMED)],
   ] as const) {
      it(`drops one ${which}, marked as the package's there`, async () => {
         await duckdb.runSQL(`CREATE TABLE ${NAMED} AS SELECT 1 AS x`);
         await mark();
         const { runs } = await reclaim(recorded);
         expect(await tables()).toEqual([]);
         expect(runs.has("r1")).toBe(false);
      });

      it(`keeps one ${which} with no mark, and does not owe it`, async () => {
         await duckdb.runSQL(`CREATE TABLE ${NAMED} AS SELECT 1 AS x`);
         const { runs } = await reclaim(recorded);
         expect(await tables()).toEqual([NAMED]);
         expect(runs.has("r1")).toBe(false);
      });

      it(`keeps one ${which} whose mark names another place`, async () => {
         await duckdb.runSQL(`CREATE TABLE elsewhere AS SELECT 1 AS x`);
         await mark("elsewhere");
         await duckdb.runSQL(`ALTER TABLE elsewhere RENAME TO ${NAMED}`);
         const { runs } = await reclaim(recorded);
         expect(await tables()).toEqual([NAMED]);
         expect(runs.has("r1")).toBe(false);
      });

      it(`owes one ${which} while its mark cannot be read, then keeps it unmarked`, async () => {
         await duckdb.runSQL(`CREATE TABLE ${NAMED} AS SELECT 1 AS x`);
         refuseProbe = true;
         const { runs, reclaimer } = await reclaim(recorded);
         expect(await tables()).toEqual([NAMED]);
         expect(runs.has("r1")).toBe(true);
         refuseProbe = false;
         await reclaimer.retryVetoedReclaims("e1", "pkg");
         expect(await tables()).toEqual([NAMED]);
         expect(runs.has("r1")).toBe(false);
      });
   }

   /** The staging and backup copies a crash of `run(NAMED)`'s build can leave. */
   const BACKUP = backupNameOf(NAMED, "orders");
   const COPIES = [...stagingNamesOf(NAMED, "orders"), BACKUP].sort();
   /** Leave the copies, the backup marked as `owner`'s at the name it had. */
   const crashed = async (owner: string | undefined = OWNER) => {
      for (const name of COPIES) {
         await duckdb.runSQL(`CREATE TABLE ${name} AS SELECT 1 AS x`);
      }
      if (owner === undefined) return;
      const mark = ownedTableComment(owner, `db.main.${NAMED}`);
      await duckdb.runSQL(`COMMENT ON TABLE ${BACKUP} IS '${mark}'`);
   };
   const warned = async (fn: () => Promise<unknown>) => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         await fn();
         return (warn.mock.calls as unknown as [string, unknown][]).filter(
            ([message]) => String(message).startsWith("Keeping the table"),
         );
      } finally {
         warn.mockRestore();
      }
   };

   for (const [which, recorded] of [
      ["a committed run built", run(NAMED)],
      ["a failed run recorded", failedRun(NAMED)],
   ] as const) {
      it(`drops the copies beside one ${which} that is gone, and says nothing is kept`, async () => {
         await crashed();
         await duckdb.runSQL("CREATE TABLE orders_report_2 AS SELECT 1 AS x");
         expect(await warned(() => reclaim(recorded))).toEqual([]);
         expect(await tables()).toEqual(["orders_report_2"]);
      });

      it(`leaves the copies beside one ${which} that it keeps, and names them`, async () => {
         await crashed();
         await duckdb.runSQL(`CREATE TABLE ${NAMED} AS SELECT 1 AS x`);
         const lines = await warned(() => reclaim(recorded));
         expect(await tables()).toEqual([NAMED, ...COPIES].sort());
         expect(lines).toHaveLength(1);
         expect(lines[0][1]).toMatchObject({
            physicalTableName: NAMED,
            guard: "not_marked",
         });
         expect(
            (
               lines[0][1] as { copiesNotChecked: string[] }
            ).copiesNotChecked.sort(),
         ).toEqual([...COPIES, runBackupNameOf(NAMED, "r1")].sort());
      });
   }

   it("keeps the backup beside a name that is gone unless it carries the package's mark", async () => {
      await crashed();
      await duckdb.runSQL(`COMMENT ON TABLE ${BACKUP} IS NULL`);
      const { runs } = await reclaim(run(NAMED));
      expect(await tables()).toEqual([BACKUP]);
      expect(runs.has("r1")).toBe(false);

      await duckdb.runSQL(`DROP TABLE ${BACKUP}`);
      await crashed("elsewhere/pkg");
      await reclaim(run(NAMED));
      expect(await tables()).toEqual([BACKUP]);
   });

   it("owes a name that is gone while its backup's mark cannot be read", async () => {
      await crashed();
      afterProbe = async () => {
         refuseProbe = true;
      };
      const { runs, reclaimer } = await reclaim(run(NAMED));
      expect(await tables()).toEqual(COPIES);
      expect(runs.has("r1")).toBe(true);
      refuseProbe = false;
      await reclaimer.retryVetoedReclaims("e1", "pkg");
      expect(await tables()).toEqual([]);
      expect(runs.has("r1")).toBe(false);
   });

   it("keeps the table and the backup when only an error's text says the dataset is gone, and is not held by it", async () => {
      await duckdb.runSQL(`CREATE TABLE ${NAMED} AS SELECT 1 AS x`);
      await crashed();
      datasetGone = true;
      const { runs } = await reclaim(run(NAMED));
      expect(await tables()).toEqual([BACKUP, NAMED].sort());
      expect(runs.has("r1")).toBe(false);
   });

   it("names the backup it leaves when an error's text says the dataset is gone", async () => {
      await crashed();
      datasetGone = true;
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      try {
         await reclaim(run(NAMED));
         const line = (info.mock.calls as unknown as [string, unknown][]).find(
            ([message]) => String(message).startsWith("No table found at"),
         );
         expect(line?.[1]).toMatchObject({
            copiesNotChecked: [BACKUP, runBackupNameOf(NAMED, "r1")],
         });
      } finally {
         info.mockRestore();
      }
      expect(await tables()).toEqual([BACKUP]);
   });

   it("names the run's own backup beside a name that is gone, and leaves it", async () => {
      const own = runBackupNameOf(NAMED, "r1");
      await duckdb.runSQL(`CREATE TABLE ${own} AS SELECT 1 AS x`);
      const info = spyOn(logger, "info").mockImplementation(() => logger);
      try {
         await reclaim(run(NAMED));
         const line = (info.mock.calls as unknown as [string, unknown][]).find(
            ([message]) => String(message).startsWith("No table found at"),
         );
         expect(line?.[1]).toMatchObject({ copiesNotChecked: [own] });
      } finally {
         info.mockRestore();
      }
      expect(await tables()).toEqual([own]);
   });

   for (const [which, recordedAs] of [
      ["a committed run built", run],
      ["a failed run recorded", failedRun],
   ] as const) {
      it(`keeps one ${which} on a connection with no mark, whatever its name ends with`, async () => {
         const name = "orders__x0123456789abcdef__g1";
         await duckdb.runSQL(`CREATE TABLE ${name} AS SELECT 1 AS x`);
         const { runs } = await reclaim(recordedAs(name));
         expect(await tables()).toEqual([name]);
         expect(runs.has("r1")).toBe(false);
      });
   }

   it("drops only the copies when another table takes the name after it was found gone", async () => {
      await crashed();
      afterProbe = async () => {
         await duckdb.runSQL(`CREATE TABLE ${NAMED} AS SELECT 1 AS x`);
      };
      await reclaim(run(NAMED));
      expect(await tables()).toEqual([NAMED]);
   });
});
