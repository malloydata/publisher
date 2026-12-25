// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, describe, expect, it } from "bun:test";
import { DuckDBConnection } from "./DuckDBConnection";
import {
   DuplicateActiveMaterializationError,
   MaterializationRepository,
} from "./MaterializationRepository";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import { Client } from "pg";
import { openSpecCatalog, SPEC_BACKEND } from "../../test_helpers/spec_catalog";

// Capture the SQL + params of reads (all) and writes (run) without touching a
// real DuckDB.
function fakeRepo() {
   const calls: Array<{ sql: string; params: unknown[] }> = [];
   const runCalls: Array<{ sql: string; params: unknown[] }> = [];
   const db = {
      all: async (sql: string, params: unknown[]) => {
         calls.push({ sql, params });
         return [];
      },
      run: async (sql: string, params: unknown[]) => {
         runCalls.push({ sql, params });
      },
      transaction: async <T>(fn: (tx: unknown) => Promise<T>) => fn(db),
   } as unknown as DuckDBConnection;
   return { repo: new MaterializationRepository(db), calls, runCalls };
}

describe("MaterializationRepository list bounds", () => {
   it("per-package list is unbounded when no limit is given (no LIMIT clause)", async () => {
      const { repo, calls } = fakeRepo();
      await repo.list("env-1", "pkg-a");
      expect(calls[0].sql).not.toContain("LIMIT");
      expect(calls[0].sql).not.toContain("OFFSET");
      expect(calls[0].params).toEqual(["env-1", "pkg-a"]);
   });

   it("per-package list honors an explicit limit/offset", async () => {
      const { repo, calls } = fakeRepo();
      await repo.list("env-1", "pkg-a", { limit: 5, offset: 10 });
      expect(calls[0].sql).toContain("LIMIT ?");
      expect(calls[0].sql).toContain("OFFSET ?");
      expect(calls[0].params).toEqual(["env-1", "pkg-a", 5, 10]);
   });
});

// The restart-recovery anchor (MaterializationScheduler.recoveryAnchor) hangs on
// getLatestScheduledFireAt's `json_extract_string(metadata,'$.trigger')` filter,
// which a fake db can't exercise. Drive the real query against an in-memory
// DuckDB so the trigger filter and ORDER BY are covered, not just the SQL shape.
describe("MaterializationRepository.getLatestScheduledFireAt (real DuckDB)", () => {
   const ENV_ID = "env-sched";
   const PKG = "pkg-a";
   const dbs: { close: () => Promise<void> }[] = [];

   afterEach(async () => {
      while (dbs.length) await dbs.pop()!.close();
   });

   async function freshRepo(): Promise<{
      db: CatalogDriver;
      repo: MaterializationRepository;
   }> {
      // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
      const catalog = await openSpecCatalog();
      dbs.push(catalog);
      const db = catalog.db;
      // materializations.environment_id is a FK to environments(id).
      await db.run(
         `INSERT INTO environments (id, name, path, created_at, updated_at)
          VALUES (?, ?, ?, ?, ?)`,
         [
            ENV_ID,
            "sched-env",
            "/tmp/sched-env",
            "2026-01-01T00:00:00.000Z",
            "2026-01-01T00:00:00.000Z",
         ],
      );
      return { db, repo: new MaterializationRepository(db) };
   }

   // Insert a terminal run directly (active_key NULL so repeated inserts for the
   // same package don't trip the unique active-key index). `trigger === undefined`
   // stores metadata NULL; `null` stores a trigger-less object; a string stores
   // that trigger.
   async function insertRun(
      db: CatalogDriver,
      id: string,
      createdAt: string,
      trigger: string | null | undefined,
   ): Promise<void> {
      const metadata =
         trigger === undefined
            ? null
            : JSON.stringify(
                 trigger === null ? { note: "manual" } : { trigger },
              );
      // The trigger column beside it, as every release from 0.26.2 writes
      // it; it alone is read (#2852).
      await db.run(
         `INSERT INTO materializations
            (id, environment_id, package_name, status, active_key, metadata, manifest, created_at, updated_at, trigger)
          VALUES (?, ?, ?, 'MANIFEST_FILE_READY', NULL, ?, NULL, ?, ?, ?)`,
         [id, ENV_ID, PKG, metadata, createdAt, createdAt, trigger ?? null],
      );
   }

   const day = (d: string) => `2026-${d}T12:00:00.000Z`;

   it("returns the created_at of the newest SCHEDULER run", async () => {
      const { db, repo } = await freshRepo();
      await insertRun(db, "s1", day("01-15"), "scheduler");
      await insertRun(db, "s2", day("03-15"), "scheduler");
      const at = await repo.getLatestScheduledFireAt(ENV_ID, PKG);
      expect(at).not.toBeNull();
      expect(at!.toISOString().slice(0, 10)).toBe("2026-03-15");
   });

   it("reads only today's `scheduler` spelling, not an older server's `SCHEDULER`", async () => {
      const { db, repo } = await freshRepo();
      await insertRun(db, "s1", day("04-15"), "scheduler");
      await insertRun(db, "s2", day("05-15"), "SCHEDULER");
      const at = await repo.getLatestScheduledFireAt(ENV_ID, PKG);
      expect(at!.toISOString().slice(0, 10)).toBe("2026-04-15");
   });

   it("ignores ON_DEMAND and trigger-less runs even when they are newer", async () => {
      const { db, repo } = await freshRepo();
      await insertRun(db, "s1", day("02-01"), "scheduler"); // the only match
      await insertRun(db, "d1", day("06-01"), "ON_DEMAND"); // newer, wrong trigger
      await insertRun(db, "n1", day("07-01"), null); // newer, no trigger key
      await insertRun(db, "m1", day("08-01"), undefined); // newer, metadata NULL
      const at = await repo.getLatestScheduledFireAt(ENV_ID, PKG);
      expect(at).not.toBeNull();
      expect(at!.toISOString().slice(0, 10)).toBe("2026-02-01");
   });

   it("returns null when the package has no SCHEDULER run", async () => {
      const { db, repo } = await freshRepo();
      await insertRun(db, "d1", day("06-01"), "ON_DEMAND");
      await insertRun(db, "m1", day("07-01"), undefined);
      expect(await repo.getLatestScheduledFireAt(ENV_ID, PKG)).toBeNull();
   });

   it("scopes to the requested package (ignores another package's SCHEDULER run)", async () => {
      const { db, repo } = await freshRepo();
      await db.run(
         `INSERT INTO materializations
            (id, environment_id, package_name, status, active_key, metadata, manifest, created_at, updated_at)
          VALUES (?, ?, 'other-pkg', 'MANIFEST_FILE_READY', NULL, ?, NULL, ?, ?)`,
         [
            "x1",
            ENV_ID,
            JSON.stringify({ trigger: "SCHEDULER" }),
            day("09-01"),
            day("09-01"),
         ],
      );
      expect(await repo.getLatestScheduledFireAt(ENV_ID, PKG)).toBeNull();
   });
});

// The publisher tracks materialization *records*; dropping the physical tables
// is the caller's responsibility, through the connection. These cascade deletes therefore remove records only — they
// must never issue DDL — so a materialized table intentionally outlives the
// record when an environment or package is deleted. Locking that in guards the
// contract against a future refactor that "helpfully" adds a DROP here (which
// would fire against a possibly-already-torn-down connection on env delete).
//
// This pins DDL out of the low-level record deletes; it does not close the
// standalone GC gap (#901: nothing drops those tables today, so they accumulate
// in the warehouse). #901's best-effort drop-before-teardown lives ABOVE these
// methods, so adding it completes the design and leaves this test green.
describe("MaterializationRepository cascade deletes are records-only", () => {
   it("deleteByEnvironmentId deletes the runs, their targets and the generation marks, and issues no DDL", async () => {
      const { repo, runCalls } = fakeRepo();
      await repo.deleteByEnvironmentId("env-1");
      expect(runCalls.map((c) => c.sql)).toEqual([
         "DELETE FROM materialization_targets WHERE environment_id = ?",
         "DELETE FROM stored_generation_marks WHERE environment_id = ?",
         "DELETE FROM materializations WHERE environment_id = ?",
      ]);
      for (const call of runCalls) {
         expect(call.sql).not.toContain("DROP");
         expect(call.params).toEqual(["env-1"]);
      }
   });
});

// The version a run built, and the slot it holds while active: one run per
// package by default, one per version for a run that writes only its own
// version's tables.
describe("MaterializationRepository versions (real DuckDB)", () => {
   const ENV_ID = "env-v";
   const PKG = "pkg-v";
   const dbs: { close: () => Promise<void> }[] = [];

   afterEach(async () => {
      while (dbs.length) await dbs.pop()!.close();
   });

   async function freshRepo(): Promise<MaterializationRepository> {
      // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
      const catalog = await openSpecCatalog();
      dbs.push(catalog);
      const db = catalog.db;
      await db.run(
         `INSERT INTO environments (id, name, path, created_at, updated_at)
          VALUES (?, 'v-env', '/tmp/v-env', now(), now())`,
         [ENV_ID],
      );
      return new MaterializationRepository(db);
   }

   it("raises a generation mark with the record naming it, never lowers it, and keeps it past the record's delete", async () => {
      const repo = await freshRepo();
      const run = await repo.create(ENV_ID, PKG, "PENDING");
      const written = (generation: number) => ({
         writes: [
            {
               sourceEntityId: "addr-1",
               physicalTableName: "t1",
               connectionName: "wh",
               generation,
            },
         ],
      });
      await repo.update(run.id, { metadata: written(5) });
      expect(await repo.generationMarks(ENV_ID, PKG)).toEqual([
         { address: "addr-1", generation: 5 },
      ]);
      // A later record naming a lower generation leaves the mark.
      await repo.update(run.id, { metadata: written(3) });
      await repo.deleteById(run.id);
      expect(await repo.generationMarks(ENV_ID, PKG)).toEqual([
         { address: "addr-1", generation: 5 },
      ]);
      expect(await repo.generationMarks(ENV_ID, "other")).toEqual([]);
      await repo.deleteByEnvironmentId(ENV_ID);
      expect(await repo.generationMarks(ENV_ID, PKG)).toEqual([]);
   });

   it("raises every mark a record names in one statement, inside the record's transaction", async () => {
      const catalog = await openSpecCatalog();
      dbs.push(catalog);
      const { db } = catalog;
      const inTransaction: string[] = [];
      const counting = new Proxy(db, {
         get(target, key) {
            if (key === "transaction") {
               return <T>(fn: (tx: CatalogQueries) => Promise<T>) =>
                  target.transaction((tx) =>
                     fn({
                        run: (sql, params) => {
                           inTransaction.push(sql);
                           return tx.run(sql, params);
                        },
                        all: (sql, params) => tx.all(sql, params),
                        get: (sql, params) => tx.get(sql, params),
                     }),
                  );
            }
            const value = Reflect.get(target, key, target);
            return typeof value === "function" ? value.bind(target) : value;
         },
      });
      await db.run(
         `INSERT INTO environments (id, name, path, created_at, updated_at)
          VALUES (?, 'v-env', '/tmp/v-env', now(), now())`,
         [ENV_ID],
      );
      const repo = new MaterializationRepository(counting);
      const run = await repo.create(ENV_ID, PKG, "PENDING");
      const record = (generationOf: (i: number) => number) => ({
         metadata: {
            writes: Array.from({ length: 200 }, (_, i) => ({
               sourceEntityId: `addr-${i}`,
               physicalTableName: `t${i}`,
               connectionName: "wh",
               generation: generationOf(i),
            })),
         },
      });
      await repo.update(
         run.id,
         record(() => 5),
      );
      // One mark lower, one higher, the rest as they were.
      inTransaction.length = 0;
      await repo.update(
         run.id,
         record((i) => (i === 0 ? 3 : i === 1 ? 9 : 5)),
      );
      expect(
         inTransaction.filter((sql) => sql.includes("stored_generation_marks")),
      ).toHaveLength(1);
      const marks = new Map(
         (await repo.generationMarks(ENV_ID, PKG)).map((m) => [
            m.address,
            m.generation,
         ]),
      );
      expect(marks.size).toBe(200);
      expect([
         marks.get("addr-0"),
         marks.get("addr-1"),
         marks.get("addr-2"),
      ]).toEqual([5, 9, 5]);
   });

   it("records the version a run built, and null for a package with none", async () => {
      const repo = await freshRepo();
      const versioned = await repo.create(ENV_ID, PKG, "PENDING", null, {
         version: "1.2.0",
      });
      expect(versioned.version).toBe("1.2.0");
      expect((await repo.getById(versioned.id))?.version).toBe("1.2.0");
      const plain = await repo.create(ENV_ID, "other", "PENDING");
      expect(plain.version).toBeNull();
   });

   it("lets each version hold its own slot, but never two runs one slot", async () => {
      const repo = await freshRepo();
      const v1 = await repo.create(ENV_ID, PKG, "PENDING", null, {
         version: "1.0.0",
         lockVersion: "1.0.0",
      });
      const v2 = await repo.create(ENV_ID, PKG, "PENDING", null, {
         version: "2.0.0",
         lockVersion: "2.0.0",
      });
      // The package's own slot is a third, separate one.
      const shared = await repo.create(ENV_ID, PKG, "PENDING", null, {
         version: "2.0.0",
      });
      await expect(
         repo.create(ENV_ID, PKG, "PENDING", null, {
            version: "1.0.0",
            lockVersion: "1.0.0",
         }),
      ).rejects.toBeInstanceOf(DuplicateActiveMaterializationError);
      await expect(repo.create(ENV_ID, PKG, "PENDING")).rejects.toBeInstanceOf(
         DuplicateActiveMaterializationError,
      );

      expect((await repo.getActive(ENV_ID, PKG, "1.0.0"))?.id).toBe(v1.id);
      expect((await repo.getActive(ENV_ID, PKG, "2.0.0"))?.id).toBe(v2.id);
      expect((await repo.getActive(ENV_ID, PKG))?.id).toBe(shared.id);
   });

   it("keeps a run's slot while it moves between active states, and frees it at the end", async () => {
      const repo = await freshRepo();
      const run = await repo.create(ENV_ID, PKG, "PENDING", null, {
         version: "1.0.0",
         lockVersion: "1.0.0",
      });
      await repo.update(run.id, { status: "MANIFEST_ROWS_READY" });
      expect((await repo.getActive(ENV_ID, PKG, "1.0.0"))?.id).toBe(run.id);
      // Still not the package's slot: an auto-run of the package can start.
      expect(await repo.getActive(ENV_ID, PKG)).toBeNull();

      await repo.update(run.id, { status: "MANIFEST_FILE_READY" });
      expect(await repo.getActive(ENV_ID, PKG, "1.0.0")).toBeNull();
      const next = await repo.create(ENV_ID, PKG, "PENDING", null, {
         version: "1.0.0",
         lockVersion: "1.0.0",
      });
      expect((await repo.getActive(ENV_ID, PKG, "1.0.0"))?.id).toBe(next.id);
   });

   it("lists one version's runs, with or without those from before any version", async () => {
      const repo = await freshRepo();
      const legacy = await repo.create(ENV_ID, PKG, "CANCELLED");
      const v1 = await repo.create(ENV_ID, PKG, "CANCELLED", null, {
         version: "1.0.0",
      });
      const v2 = await repo.create(ENV_ID, PKG, "CANCELLED", null, {
         version: "2.0.0",
      });
      const ids = async (
         options?: Parameters<MaterializationRepository["list"]>[2],
      ) => (await repo.list(ENV_ID, PKG, options)).map((m) => m.id).sort();

      expect(await ids({ version: "1.0.0" })).toEqual([v1.id]);
      expect(await ids({ version: "1.0.0", includeUnversioned: true })).toEqual(
         [legacy.id, v1.id].sort(),
      );
      expect(await ids()).toEqual([legacy.id, v1.id, v2.id].sort());
   });
});

// The store's edges a run reads through: what a write returns, what a
// collision on anything but the active slot raises, and what a corrupt JSON
// column reads as.
describe("MaterializationRepository edges (real DuckDB)", () => {
   const ENV_ID = "env-e";
   const PKG = "pkg-e";
   const dbs: { close: () => Promise<void> }[] = [];

   afterEach(async () => {
      while (dbs.length) await dbs.pop()!.close();
   });

   async function freshDb(): Promise<{
      db: CatalogDriver;
      repo: MaterializationRepository;
   }> {
      // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
      const catalog = await openSpecCatalog();
      dbs.push(catalog);
      const db = catalog.db;
      await db.run(
         `INSERT INTO environments (id, name, path, created_at, updated_at)
          VALUES (?, 'e-env', '/tmp/e-env', now(), now())`,
         [ENV_ID],
      );
      return { db, repo: new MaterializationRepository(db) };
   }

   it("update returns the row as written", async () => {
      const { repo } = await freshDb();
      const run = await repo.create(ENV_ID, PKG, "PENDING");
      const updated = await repo.update(run.id, {
         status: "MANIFEST_ROWS_READY",
         metadata: { a: 1 },
      });
      expect(updated.id).toBe(run.id);
      expect(updated.status).toBe("MANIFEST_ROWS_READY");
      expect(updated.metadata).toEqual({ a: 1 });
   });

   it("never reads back a failed source an older release mirrored into a run's entries", async () => {
      // Releases before 0.25.0 also wrote a failed source into `entries`,
      // carrying `error` and naming a table its build never created: under
      // auto-run's stable names, the previous generation's real table. A
      // run at rest in publisher.db must not hand it to serving or reuse.
      const { repo } = await freshDb();
      const run = await repo.create(ENV_ID, PKG, "PENDING");
      await repo.update(run.id, {
         status: "MANIFEST_FILE_READY",
         manifest: {
            builtAt: "2026-12-01T00:00:00.000Z",
            entries: {
               ok: { sourceEntityId: "ok", physicalTableName: "ok_t" },
               failed: {
                  sourceEntityId: "failed",
                  physicalTableName: "failed_prior_generation",
                  error: "Permission denied while writing",
               },
            },
         } as never,
      });
      const [read] = await repo.list(ENV_ID, PKG);
      expect(Object.keys(read.manifest?.entries ?? {})).toEqual(["ok"]);
   });

   it("update of a run that is gone throws", async () => {
      const { repo } = await freshDb();
      await expect(
         repo.update("no-such-run", { status: "FAILED" }),
      ).rejects.toThrow("not found");
   });

   it("leaves an active row's slot key as it was created on an active move", async () => {
      const { db, repo } = await freshDb();
      await db.run(
         `INSERT INTO materializations (id, environment_id, package_name, status, active_key, created_at, updated_at)
          VALUES ('keyless', ?, ?, 'PENDING', NULL, now(), now())`,
         [ENV_ID, PKG],
      );
      await repo.update("keyless", { status: "MANIFEST_ROWS_READY" });
      // Every active row is created with its key; none is invented later.
      expect(await repo.getActive(ENV_ID, PKG)).toBeNull();
   });

   it("refuses a metadata or manifest that is not JSON at the write: the columns are JSON-typed", async () => {
      const { db, repo } = await freshDb();
      const run = await repo.create(ENV_ID, PKG, "CANCELLED");
      await expect(
         db.run(
            "UPDATE materializations SET metadata = '{not json' WHERE id = ?",
            [run.id],
         ),
      ).rejects.toThrow();
      expect((await repo.getById(run.id))?.metadata).toBeNull();
   });

   it("rethrows a collision that is not on the active slot", async () => {
      const { db } = await freshDb();
      await db.run(
         `INSERT INTO materializations (id, environment_id, package_name, status, created_at, updated_at)
          VALUES ('dup', ?, ?, 'FAILED', now(), now())`,
         [ENV_ID, PKG],
      );
      const repo = new MaterializationRepository({
         all: async () => {
            throw new Error(
               'Constraint Error: Duplicate key "id: dup" violates primary key constraint.',
            );
         },
         // How the embedded store tells a duplicate on one key column.
         isUniqueViolation: DuckDBConnection.prototype.isUniqueViolation,
      } as unknown as DuckDBConnection);
      const err = await repo.create(ENV_ID, PKG, "PENDING").catch((e) => e);
      expect(err).not.toBeInstanceOf(DuplicateActiveMaterializationError);
      expect(String(err)).toContain("primary key");
   });

   it("raises the active-slot conflict for a second active run of one package", async () => {
      const { repo } = await freshDb();
      await repo.create(ENV_ID, PKG, "PENDING");
      await expect(repo.create(ENV_ID, PKG, "PENDING")).rejects.toBeInstanceOf(
         DuplicateActiveMaterializationError,
      );
   });
});

describe("MaterializationRepository.updateFrom while latest (both backends)", () => {
   const ENV_ID = "env-l";
   const PKG = "pkg-l";
   const dbs: { close: () => Promise<void> }[] = [];

   afterEach(async () => {
      while (dbs.length) await dbs.pop()!.close();
   });

   /** A package whose `latest` is `latest`, and a run of 1.0.0 at its commit. */
   async function committing(latest: string | null) {
      // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
      const catalog = await openSpecCatalog();
      dbs.push(catalog);
      const db = catalog.db;
      await db.run(
         `INSERT INTO environments (id, name, path, created_at, updated_at)
          VALUES (?, 'l-env', '/tmp/l-env', now(), now())`,
         [ENV_ID],
      );
      await db.run(
         `INSERT INTO packages (id, environment_id, name, manifest_path, latest_version, created_at, updated_at)
          VALUES ('p-l', ?, ?, '/tmp/l-env/pkg', ?, now(), now())`,
         [ENV_ID, PKG, latest],
      );
      const repo = new MaterializationRepository(db);
      const run = await repo.create(ENV_ID, PKG, "MANIFEST_ROWS_READY", null, {
         version: "1.0.0",
      });
      return { db, repo, run };
   }

   const commit = (repo: MaterializationRepository, id: string) =>
      repo.updateFrom(
         id,
         { status: "MANIFEST_FILE_READY" },
         ["MANIFEST_ROWS_READY"],
         "1.0.0",
      );

   it("writes while the package's latest is the run's version, or unset", async () => {
      for (const latest of ["1.0.0", null]) {
         const { repo, run } = await committing(latest);
         expect((await commit(repo, run.id))?.status).toBe(
            "MANIFEST_FILE_READY",
         );
      }
   });

   it("writes nothing once latest has moved off the run's version", async () => {
      const { repo, run } = await committing("2.0.0");
      expect(await commit(repo, run.id)).toBeNull();
      expect((await repo.getById(run.id))?.status).toBe("MANIFEST_ROWS_READY");
   });

   it.skipIf(SPEC_BACKEND !== "postgres")(
      "on Postgres, waits for a move of latest not yet committed, and writes nothing once it commits",
      async () => {
         const { db, repo, run } = await committing("1.0.0");
         const schema = (await db.get<{ schema: string }>(
            "SELECT current_schema() AS schema",
         ))!.schema;
         const mover = new Client({
            connectionString: process.env.PUBLISHER_TEST_POSTGRES_URL,
         });
         await mover.connect();
         try {
            await mover.query(`SET search_path TO "${schema}"`);
            let settled = false;
            // A failed expectation before the COMMIT leaves the move to
            // mover.end(), which ends its session and so rolls it back.
            await mover.query("BEGIN TRANSACTION");
            await mover.query(
               "UPDATE packages SET latest_version = '2.0.0' WHERE environment_id = $1 AND name = $2",
               [ENV_ID, PKG],
            );
            const writing = commit(repo, run.id).finally(() => {
               settled = true;
            });
            await new Promise((resolve) => setTimeout(resolve, 300));
            // Held by the move's row lock, not answered from the value
            // before it.
            expect(settled).toBe(false);
            await mover.query("COMMIT");
            expect(await writing).toBeNull();
         } finally {
            await mover.end();
         }
         expect((await repo.getById(run.id))?.status).toBe(
            "MANIFEST_ROWS_READY",
         );
      },
   );
});
