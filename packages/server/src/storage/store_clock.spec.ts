// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Every time in the store is UTC, in a column without a zone (#2847). It is
// the server's own clock, written as a UTC text: the database's `now()` has the
// session's zone, and a cast to TIMESTAMP keeps that zone's wall time.

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { openSpecCatalog } from "../test_helpers/spec_catalog";
import { textsUnder } from "../test_helpers/sql_texts";
import type { CatalogDriver } from "./catalog_driver";
import type { ResourceRepository } from "./DatabaseInterface";
import { createDuckDBRepository } from "./duckdb/DuckDBRepository";

const DATABASE_CLOCK =
   /\b(now|get_current_timestamp|transaction_timestamp|statement_timestamp|clock_timestamp|timeofday|today)\s*\(|\b(current_(timestamp|date|time)|local(timestamp|time))\b/i;

describe("the times the store holds", () => {
   it("are never the database's own clock", () => {
      expect(
         textsUnder(__dirname)
            .filter(({ text }) => DATABASE_CLOCK.test(text))
            .map(({ file, line, text }) => `${file}:${line} ${text}`),
      ).toEqual([]);
   });

   it("finds each way to ask for that clock, and not the server's", () => {
      for (const sql of [
         "VALUES (?, now())",
         "SET updated_at = NOW ()",
         "DEFAULT CURRENT_TIMESTAMP",
         "SELECT clock_timestamp()",
         "current_date",
      ]) {
         expect(sql).toMatch(DATABASE_CLOCK);
      }
      expect("created_at, updated_at").not.toMatch(DATABASE_CLOCK);
   });
});

describe("a time that is written and read back", () => {
   let db: CatalogDriver;
   let close: () => Promise<void>;
   let repo: ResourceRepository;

   beforeEach(async () => {
      // On this run's backend, in a session that is not in UTC: its own clock,
      // cast to a TIMESTAMP, is then hours off, wherever this runs.
      ({ db, close } = await openSpecCatalog());
      await db.run("SET TimeZone = 'America/St_Johns'");
      repo = createDuckDBRepository(db);
   });
   afterEach(() => close());

   it("is the same instant, and is stored as its UTC wall time", async () => {
      const before = Date.now();
      const { id } = await repo.createEnvironment({ name: "e", path: "/e" });
      // From the store: `createEnvironment` answers the time it was given.
      const env = (await repo.getEnvironmentById(id))!;
      const run = await repo.createMaterialization(env.id, "p", "PENDING");
      const at = new Date("2026-07-01T23:30:00.000Z");
      await repo.updateMaterialization(run.id, { startedAt: at });
      const after = Date.now();

      const read = (await repo.getMaterializationById(run.id))!;
      expect(read.startedAt).toEqual(at);
      for (const { createdAt } of [read, env]) {
         expect(createdAt.getTime()).toBeGreaterThanOrEqual(before);
         expect(createdAt.getTime()).toBeLessThanOrEqual(after);
      }
      const stored = await db.get<{ text: string }>(
         "SELECT CAST(started_at AS VARCHAR) AS text FROM materializations WHERE id = ?",
         [run.id],
      );
      expect(stored?.text).toBe("2026-07-01 23:30:00");
      const { lease_expires_at: lease } = (await db.get<{
         lease_expires_at: Date;
      }>("SELECT lease_expires_at FROM materializations WHERE id = ?", [
         run.id,
      ]))!;
      expect(new Date(lease).getTime()).toBeGreaterThan(before);
      expect(new Date(lease).getTime()).toBeLessThan(after + 3_600_000);
   });
});
