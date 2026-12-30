// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * 0042 to 0045: the tables and columns that 0.31.3 no longer reads or writes
 * leave the store. The store starts as 0.31.x keeps it (every migration
 * through 0041) with a row in every table, and is stopped at each step. Runs
 * on the backend the run names, embedded or Postgres (spec_catalog.ts).
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { openSpecDriver } from "../../test_helpers/spec_catalog";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import { freshCatalogShape, readCatalogShape } from "../catalog_shape";
import { initializeSchema, RETRIEVAL_CACHE_TABLES } from "../duckdb/schema";
import { shapeDifferences } from "../duckdb/schema_shape";
import { MIGRATIONS } from "./index";
import type { Migration } from "./migration";
import { LEDGER_TABLE, migrate, readLedger } from "./runner";

const RELEASE_031 = MIGRATIONS.filter((m) => m.id <= 41);
const DROPS = MIGRATIONS.filter((m) => m.id >= 42 && m.id <= 45);
const THROUGH_DROPS = [...RELEASE_031, ...DROPS];

const TABLES = [
   "catalog_edges",
   "catalog_nodes",
   "dimension_values",
   "entity_embeddings",
   "entity_keyphrases",
   "incremental_ledger",
];
const COLUMNS = [
   "packages.manifest_path",
   "packages.metadata",
   "version_contracts.contracts_malloy",
   "versions.git_commit_sha",
   "versions.host_owned",
];
const INDEXES = [
   "idx_packages_environment_id",
   "idx_versions_environment_package",
   "idx_versions_package_seq",
];

const LEDGER_LEFT = `SELECT table_name FROM information_schema.tables
  WHERE table_catalog = current_database() AND table_schema = current_schema()
     AND table_name = '${LEDGER_TABLE}'`;

type Rows = Map<string, Record<string, unknown>[]>;

let db: CatalogDriver;
let close: () => Promise<void>;
let before: Rows;

beforeEach(async () => {
   ({ db, close } = await openSpecDriver());
   await migrate(db, RELEASE_031);
   await seedEveryTable();
   before = await readEveryTable();
});

afterEach(async () => {
   await close();
});

function sample(type: string): unknown {
   if (/\[\]$/.test(type)) return "[0.5]";
   if (type === "ARRAY") return "{0.5}"; // Postgres's name for any array type
   if (/^TIMESTAMP/i.test(type)) return "2026-01-01 00:00:00";
   if (/^BOOLEAN/i.test(type)) return true;
   if (/INT|DOUBLE|FLOAT|REAL|NUMERIC/i.test(type)) return 1;
   if (/^JSON/i.test(type)) return '{"k":"v"}';
   return "v";
}

/** One row in every table; each text is "v", so every foreign key holds. */
async function seedEveryTable(): Promise<void> {
   const columns = await db.all<{ t: string; c: string; ty: string }>(
      `SELECT table_name AS t, column_name AS c, data_type AS ty
         FROM information_schema.columns
        WHERE table_catalog = current_database() AND table_schema = current_schema()
        ORDER BY table_name, ordinal_position`,
   );
   let left = [...new Set(columns.map((c) => c.t))].filter(
      (t) => t !== LEDGER_TABLE,
   );
   while (left.length > 0) {
      const failed: string[] = [];
      let last: unknown;
      for (const table of left) {
         const cols = columns.filter((c) => c.t === table);
         try {
            await db.run(
               `INSERT INTO ${table} (${cols.map((c) => `"${c.c}"`).join(", ")})
                VALUES (${cols.map((c) => (c.ty.endsWith("[]") ? `CAST(? AS ${c.ty})` : "?")).join(", ")})`,
               cols.map((c) => sample(c.ty)),
            );
         } catch (error) {
            failed.push(table);
            last = error;
         }
      }
      if (failed.length === left.length) throw last;
      left = failed;
   }
}

async function tableNames(): Promise<string[]> {
   const rows = await db.all<{ t: string }>(
      `SELECT table_name AS t FROM information_schema.tables
        WHERE table_catalog = current_database() AND table_schema = current_schema()
        ORDER BY table_name`,
   );
   return rows.map((row) => row.t).filter((t) => t !== LEDGER_TABLE);
}

async function readEveryTable(): Promise<Rows> {
   const rows: Rows = new Map();
   for (const table of await tableNames()) {
      rows.set(table, await db.all(`SELECT * FROM ${table}`));
   }
   return rows;
}

async function indexNames(): Promise<string[]> {
   const rows = await db.all<{ i: string }>(
      db.dialect === "postgres"
         ? "SELECT indexname AS i FROM pg_indexes WHERE schemaname = current_schema()"
         : "SELECT index_name AS i FROM duckdb_indexes() WHERE database_name = current_database()",
   );
   return rows.map((row) => row.i).filter((i) => INDEXES.includes(i));
}

/** Every table and column that stays holds what it held; the rest is gone. */
async function expectOnlyTheDropsGone(): Promise<void> {
   const after = await readEveryTable();
   expect([...after.keys()]).toEqual(
      [...before.keys()].filter((t) => !TABLES.includes(t)),
   );
   for (const [table, rows] of after) {
      const kept = before
         .get(table)!
         .map((row) =>
            Object.fromEntries(
               Object.entries(row).filter(
                  ([c]) => !COLUMNS.includes(`${table}.${c}`),
               ),
            ),
         );
      expect(kept).toHaveLength(1);
      expect([table, rows]).toEqual([table, kept]);
   }
   expect((await indexNames()).sort()).toEqual(INDEXES);
   // Unique still: no second version of the package takes the same `seq`.
   await expect(
      db.run(
         `INSERT INTO versions (version_id, environment_id, package_name, dir_name, content_hash, archive_status, seq, created_at, updated_at)
          SELECT 'w', environment_id, package_name, dir_name, content_hash, archive_status, seq, created_at, updated_at FROM versions`,
      ),
   ).rejects.toThrow(/duplicate key/i);
}

/** What a 0.31.x that retired nothing, or 0.31.3, finds wrong with the store. */
async function refusedBy(retired: {
   tables: string[];
   columns: string[];
}): Promise<string[]> {
   const declared = await freshCatalogShape(db, async (scratch) => {
      for (const migration of RELEASE_031) await applyTo(scratch, migration);
   });
   return shapeDifferences(
      declared,
      await readCatalogShape(db),
      retired,
   ).sort();
}

const applyTo = (driver: CatalogDriver, migration: Migration) =>
   driver.transaction(async (tx) => {
      const statements = async () => {
         for (const statement of migration.statements) await tx.run(statement);
      };
      await (migration.run ? migration.run(tx, statements) : statements());
   });

describe("0042 to 0045: a store of 0.31.x with a row in every table", () => {
   it("loses the unused tables and columns, and keeps every other value and index", async () => {
      expect(before.size).toBeGreaterThan(TABLES.length);
      expect((await migrate(db, THROUGH_DROPS)).applied).toHaveLength(4);
      await expectOnlyTheDropsGone();
      expect((await migrate(db, THROUGH_DROPS)).applied).toEqual([]);
   });

   it("is opened by 0.31.3 after each step, and refused by every release before it for host_owned", async () => {
      // RETIRED_TABLES and RETIRED_COLUMNS, as each release has them.
      for (let n = 1; n <= DROPS.length; n++) {
         await migrate(db, [...RELEASE_031, ...DROPS.slice(0, n)]);
         expect(await refusedBy({ tables: TABLES, columns: COLUMNS })).toEqual(
            [],
         );
      }
      const columns = COLUMNS.filter((c) => !c.endsWith("host_owned"));
      const refusal = await refusedBy({ tables: TABLES, columns });
      expect(refusal).toHaveLength(1);
      expect(refusal[0]).toMatch(/^versions\.host_owned .*\(column missing\)$/);
      expect(
         (await readLedger(db))
            .filter((row) => row.version >= 42 && row.version <= 45)
            .map((row) => row.compatible_with_prior),
      ).toEqual([true, true, true, true]);
   });

   for (const [i, stopped] of DROPS.entries()) {
      const upTo = [...RELEASE_031, ...DROPS.slice(0, i + 1)];

      it(`goes on after a stop behind ${stopped.name}`, async () => {
         await migrate(db, upTo);
         expect((await migrate(db, THROUGH_DROPS)).applied).toHaveLength(
            DROPS.length - i - 1,
         );
         await expectOnlyTheDropsGone();
      });

      it(`is unchanged by a stop inside ${stopped.name}, at any statement, and goes on`, async () => {
         await migrate(db, [...RELEASE_031, ...DROPS.slice(0, i)]);
         const rows = await readEveryTable();
         const indexes = await indexNames();
         for (let n = 1; n <= stopped.statements.length; n++) {
            const failing: Migration = {
               ...stopped,
               run: async (tx: CatalogQueries) => {
                  for (const s of stopped.statements.slice(0, n)) {
                     await tx.run(s);
                  }
                  throw new Error("stopped");
               },
            };
            await expect(
               migrate(db, [...upTo.slice(0, -1), failing]),
            ).rejects.toThrow("stopped");
            expect(await readEveryTable()).toEqual(rows);
            expect(await indexNames()).toEqual(indexes);
         }
         await migrate(db, THROUGH_DROPS);
         await expectOnlyTheDropsGone();
      });
   }

   it("applies the last again to a store that lost its ledger row", async () => {
      await migrate(db, THROUGH_DROPS);
      await db.run(`DELETE FROM ${LEDGER_TABLE} WHERE version = 45`);
      expect((await migrate(db, THROUGH_DROPS)).applied).toHaveLength(1);
      await expectOnlyTheDropsGone();
   });

   it("takes a store that a person dropped some of them from", async () => {
      await db.run("DROP TABLE catalog_edges");
      await db.run(
         "ALTER TABLE version_contracts DROP COLUMN contracts_malloy",
      );
      await migrate(db, THROUGH_DROPS);
      await expectOnlyTheDropsGone();
   });
});

describe("--initialize-storage on a store without them", () => {
   it("stopped after any drop, leaves a store that a plain start refuses by name and the next --initialize-storage rebuilds", async () => {
      await initializeSchema(db);
      for (let n = 1; ; n++) {
         let drops = 0;
         const stopping = new Proxy(db, {
            get(target, prop) {
               const value = Reflect.get(target, prop) as unknown;
               if (typeof value !== "function") return value;
               if (prop !== "run") return value.bind(target) as unknown;
               return async (sql: string, params?: unknown[]) => {
                  // Every later statement fails too, as after a kill.
                  if (drops >= n) throw new Error("stopped");
                  await target.run(sql, params);
                  if (sql.startsWith("DROP TABLE")) drops += 1;
               };
            },
         });
         const stopped = await initializeSchema(stopping, true).then(
            () => false,
            () => true,
         );
         expect(stopped).toBe(drops >= n);
         if (!stopped) break;
         const left = await tableNames();
         if ((await db.all(LEDGER_LEFT)).length > 0) {
            await expect(initializeSchema(db)).rejects.toThrow(
               "PUBLISHER_STORE_SCHEMA_MISMATCH",
            );
            expect(await tableNames()).toEqual(left);
         } else {
            // Only the kept retrieval caches are left: a fresh store.
            expect(
               left.filter((t) => !RETRIEVAL_CACHE_TABLES.includes(t as never)),
            ).toEqual([]);
            await initializeSchema(db);
         }
         await initializeSchema(db, true);
         expect(await db.all("SELECT * FROM packages")).toEqual([]);
         expect(await readLedger(db)).toHaveLength(MIGRATIONS.length);
      }
   });
});
