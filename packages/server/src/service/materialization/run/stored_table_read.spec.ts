// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A bind's read of its `storage=` tables (stored_table_read.ts): each entry's
 * columns read on a destination session of its own, read-only, the catalog
 * as it is now. A plain DuckDB destination file stands in for the
 * destination.
 */

import { afterAll, describe, expect, it, spyOn } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { components } from "../../../api";
import { storageDestinationRoot } from "../../connection_config";
import * as lockdown from "../../duckdb_lockdown";
import type { ManifestEntry, ObservedColumns } from "../domain/types";
import { createIsolatedBuildSession } from "./materialization_build_session";
import { readStoredEntries, type StoredTableSite } from "./stored_table_read";

type ApiConnection = components["schemas"]["Connection"];

const environmentPath = mkdtempSync(join(tmpdir(), "stored-table-read-"));
afterAll(() => rmSync(environmentPath, { recursive: true, force: true }));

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
