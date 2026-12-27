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
import { Reclaimer } from "./reclaimer";
import { parseOwnedTableMark } from "./table_mark_sql";
import { databaseTableSite } from "./table_site";
import { markOwnedTable, markedElsewhere } from "./table_ownership";

const TABLE = "orders__p0123abcd";
const OWNER = "e1/pkg";

let dir: string;
let duckdb: DuckDBConnection;
/** While set, every ownership probe (a read of duckdb_tables()) is refused. */
let refuseProbe: boolean;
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

function run(): Materialization {
   const entry: ManifestEntry = {
      sourceEntityId: "orders",
      physicalTableName: TABLE,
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
