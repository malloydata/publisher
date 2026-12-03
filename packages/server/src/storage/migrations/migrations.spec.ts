// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   SCHEMA_ERAS,
   era,
   shapeKeys,
} from "../../../tests/fixtures/stores/schema_history";
import { logger } from "../../logger";
import { DuckDBConnection } from "../duckdb/DuckDBConnection";
import { initializeSchema, RETRIEVAL_CACHE_TABLES } from "../duckdb/schema";
import { MIGRATIONS } from "./index";
import { type Migration, migrationChecksum } from "./migration";
import {
   LEDGER_TABLE,
   migrate,
   readLedger,
   StoreSchemaMismatchError,
   StoreTooNewError,
} from "./runner";

let dir: string;
const open: DuckDBConnection[] = [];

async function store(name = "publisher.db"): Promise<DuckDBConnection> {
   const db = new DuckDBConnection(path.join(dir, name));
   await db.initialize();
   open.push(db);
   return db;
}

beforeEach(() => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "store-migrations-"));
});

afterEach(async () => {
   for (const db of open.splice(0)) {
      await db.close().catch(() => undefined);
   }
   fs.rmSync(dir, { recursive: true, force: true });
});

const shapeOf = (db: DuckDBConnection) =>
   shapeKeys((q) => db.all<Record<string, unknown>>(q));

/**
 * What a release declared that no migration keeps: `build_manifests`
 * (0.0.190–0.0.205) and `materializations.build_plan` (0.0.206–0.0.208) were
 * removed from the declaration without being dropped, so a store keeps them
 * as inert relics and a fresh one never has them; and the ledger, which no
 * release before it had.
 */
function withoutRelics(shape: Record<string, string>): Record<string, string> {
   return Object.fromEntries(
      Object.entries(shape).filter(
         ([key]) =>
            !key.startsWith("build_manifests") &&
            !key.startsWith("materializations.build_plan") &&
            !key.startsWith(LEDGER_TABLE),
      ),
   );
}

/**
 * The release whose declared schema each migration completes: applying
 * migrations 1..N to an empty store gives exactly that release's shape.
 * 0001 drops a schema and 0002 builds only part of 0.0.196's, so they have
 * no entry of their own.
 */
const COMPLETES: Record<number, string> = {
   3: "0.0.196",
   4: "0.0.209",
   5: "0.0.220",
   6: "0.0.232",
   7: "0.0.236",
   8: "0.0.239",
   9: "0.0.240",
   10: "0.0.250",
   11: "0.2.4",
   12: "0.9.4",
   13: "0.11.0",
   14: "0.12.0",
   15: "0.13.0",
   16: "0.15.0",
   17: "0.18.1",
   18: "0.18.8",
   19: "0.18.9",
};

describe("the migration history", () => {
   it("covers every schema era up to the last release before the ledger, one migration per change", () => {
      const completed = new Set(Object.values(COMPLETES));
      const eras = SCHEMA_ERAS.map((e) => e.release).filter(
         // 0.0.190 is the projects schema 0001 drops; 0.0.206 declared
         // build_plan, which 0.0.209 removed without dropping.
         (release) => release !== "0.0.190" && release !== "0.0.206",
      );
      expect(eras.filter((release) => !completed.has(release))).toEqual([]);
      expect(MIGRATIONS.length).toBe(19);
   });

   for (const [id, release] of Object.entries(COMPLETES)) {
      it(`after ${id.padStart(4, "0")}, an empty store has exactly the schema ${release} declared`, async () => {
         const db = await store();
         await migrate(db, MIGRATIONS.slice(0, Number(id)));
         expect(withoutRelics(await shapeOf(db))).toEqual(
            withoutRelics(era(release).shape),
         );
      });
   }
});

/** One value of each column type the history uses, so any era's table takes a row. */
function sample(dataType: string): unknown {
   if (dataType.endsWith("[]")) return "[0.5]";
   switch (dataType) {
      case "TIMESTAMP":
         return "2026-01-01 00:00:00";
      case "BOOLEAN":
         return true;
      case "INTEGER":
      case "BIGINT":
         return 1;
      case "JSON":
         return '{"k":"v"}';
      default:
         return "v";
   }
}

/**
 * Build `release`'s store as its boot left it, one row in every table. Every
 * text column holds "v", so each foreign key (always an `environment_id` or
 * `project_id` naming an `id`) is satisfied.
 */
async function seedEra(db: DuckDBConnection, release: string): Promise<void> {
   const { ddl } = era(release);
   let pending = ddl.slice();
   while (pending.length > 0) {
      const failed: string[] = [];
      for (const statement of pending) {
         try {
            await db.run(statement);
         } catch {
            failed.push(statement);
         }
      }
      if (failed.length === pending.length) throw new Error(failed[0]);
      pending = failed;
   }
   const columns = await db.all<{
      table_name: string;
      column_name: string;
      data_type: string;
   }>(
      `SELECT table_name, column_name, data_type FROM duckdb_columns()
       WHERE schema_name = 'main' AND database_name = current_database()
       ORDER BY table_name, column_index`,
   );
   const tables = [...new Set(columns.map((c) => c.table_name))];
   let unseeded = tables;
   while (unseeded.length > 0) {
      const failed: string[] = [];
      for (const table of unseeded) {
         const cols = columns.filter((c) => c.table_name === table);
         try {
            await db.run(
               `INSERT INTO "${table}" (${cols.map((c) => `"${c.column_name}"`).join(", ")})
                VALUES (${cols.map((c) => (c.data_type.endsWith("[]") ? `?::${c.data_type}` : "?")).join(", ")})`,
               cols.map((c) => sample(c.data_type)),
            );
         } catch {
            failed.push(table);
         }
      }
      if (failed.length === unseeded.length) {
         throw new Error(`Could not seed ${failed.join(", ")}`);
      }
      unseeded = failed;
   }
}

/** Tables a migration drops on purpose, by the release whose store holds the old form. */
function droppedOnPurpose(release: string, table: string): boolean {
   const v = release.split(".").map(Number);
   const before = (a: number, b: number, c: number) =>
      v[0] < a || (v[0] === a && (v[1] < b || (v[1] === b && v[2] < c)));
   if (before(0, 0, 196)) return true; // 0001: the projects schema
   if (table === "incremental_ledger") return before(0, 0, 250); // 0009, 0010
   if (table === "entity_embeddings") return before(0, 2, 4); // 0011
   if (table === "workload_log") return true; // 0018
   return false;
}

describe("upgrading a store from each release before the ledger", () => {
   for (const { release } of SCHEMA_ERAS) {
      it(`${release}: reaches today's schema and keeps every row it was not meant to drop`, async () => {
         const db = await store();
         await seedEra(db, release);
         const before = new Map<string, Record<string, unknown>[]>();
         for (const table of new Set(
            Object.keys(era(release).shape)
               .filter((k) => k.includes("."))
               .map((k) => k.split(".")[0]),
         )) {
            before.set(table, await db.all(`SELECT * FROM "${table}"`));
         }

         const result = await migrate(db);
         expect(result.applied).toHaveLength(MIGRATIONS.length);

         const after = await shapeOf(db);
         const declared = withoutRelics(SCHEMA_ERAS.at(-1)!.shape);
         for (const [key, value] of Object.entries(declared)) {
            expect([key, after[key]]).toEqual([key, value]);
         }

         for (const [table, rows] of before) {
            const now = (
               await db.all<{ n: number }>(
                  "SELECT count(*)::INTEGER AS n FROM duckdb_tables() WHERE table_name = ? AND database_name = current_database()",
                  [table],
               )
            )[0].n
               ? await db.all<Record<string, unknown>>(
                    `SELECT * FROM "${table}"`,
                 )
               : [];
            if (droppedOnPurpose(release, table)) {
               expect(now).toEqual([]);
               continue;
            }
            expect(now).toHaveLength(rows.length);
            // Every column the release had keeps its value.
            for (const [column, value] of Object.entries(rows[0] ?? {})) {
               expect([table, column, now[0][column]]).toEqual([
                  table,
                  column,
                  value,
               ]);
            }
         }
      });
   }
});

describe("the ledger", () => {
   it("records each migration once, with its checksum, and a second run applies nothing", async () => {
      const db = await store();
      const first = await migrate(db);
      expect(first.applied).toHaveLength(MIGRATIONS.length);
      const ledger = await readLedger(db);
      expect(
         ledger.map((row) => [row.version, row.name, row.checksum]),
      ).toEqual(MIGRATIONS.map((m) => [m.id, m.name, migrationChecksum(m)]));
      expect(ledger.every((row) => row.compatible_with_prior)).toBe(true);

      const second = await migrate(db);
      expect(second.applied).toEqual([]);
      expect(await readLedger(db)).toHaveLength(MIGRATIONS.length);
   });

   it("survives a reopen: the next process reads the ledger and applies nothing", async () => {
      const first = await store();
      await migrate(first);
      await first.close();
      const reopened = await store();
      expect((await migrate(reopened)).applied).toEqual([]);
   });

   it("rolls a failing migration back with its ledger row, and the next boot applies it", async () => {
      const db = await store();
      let fail = true;
      const flaky: Migration = {
         id: MIGRATIONS.length + 1,
         name: "flaky",
         compatibleWithPrior: true,
         statements: ["CREATE TABLE flaky_probe (x INTEGER)"],
         run: async (_tx, applyStatements) => {
            await applyStatements();
            if (fail) throw new Error("injected failure after the DDL");
         },
      };
      await expect(migrate(db, [...MIGRATIONS, flaky])).rejects.toThrow(
         "injected failure",
      );
      // Reached: the DDL ran inside the transaction before the throw, and is gone.
      expect(
         await db.all(
            "SELECT 1 FROM duckdb_tables() WHERE table_name = 'flaky_probe'",
         ),
      ).toEqual([]);
      expect((await readLedger(db)).map((r) => r.version)).not.toContain(
         flaky.id,
      );
      // Everything before it committed on its own.
      expect(await readLedger(db)).toHaveLength(MIGRATIONS.length);

      fail = false;
      expect((await migrate(db, [...MIGRATIONS, flaky])).applied).toEqual([
         "0020_flaky",
      ]);
   });

   it("refuses ids out of order", async () => {
      const db = await store();
      await expect(migrate(db, [MIGRATIONS[1], MIGRATIONS[0]])).rejects.toThrow(
         "ids run 1, 2, 3",
      );
   });
});

describe("a store a newer release migrated", () => {
   async function migratedThenNewer(compatible: boolean) {
      const db = await store();
      await migrate(db);
      await db.run(
         `INSERT INTO ${LEDGER_TABLE} VALUES (?, 'from_the_future', 'x', ?, now())`,
         [MIGRATIONS.length + 1, compatible],
      );
      return db;
   }

   it("is refused with PUBLISHER_STORE_TOO_NEW when that migration says the release before it cannot read the store", async () => {
      const db = await migratedThenNewer(false);
      const tablesBefore = await db.all(
         "SELECT table_name FROM duckdb_tables() ORDER BY 1",
      );
      const refused = migrate(db);
      await expect(refused).rejects.toBeInstanceOf(StoreTooNewError);
      await expect(refused).rejects.toThrow("0020_from_the_future");
      expect(
         await db.all("SELECT table_name FROM duckdb_tables() ORDER BY 1"),
      ).toEqual(tablesBefore);
   });

   it("is opened as is when every migration it does not know says it is compatible", async () => {
      const db = await migratedThenNewer(true);
      // What such a migration may add: a table and a nullable column.
      await db.run("CREATE TABLE from_the_future (x INTEGER)");
      await db.run("ALTER TABLE versions ADD COLUMN from_the_future VARCHAR");
      const result = await migrate(db);
      expect(result.applied).toEqual([]);
      expect(result.newer).toEqual(["0020_from_the_future"]);
   });
});

describe("the shape check", () => {
   it("refuses a store that lost a declared column, naming it", async () => {
      const db = await store();
      await migrate(db);
      // DuckDB refuses DROP COLUMN on a table with an index; themes has none.
      await db.run("ALTER TABLE themes DROP COLUMN updated_at");
      const refused = migrate(db);
      await expect(refused).rejects.toBeInstanceOf(StoreSchemaMismatchError);
      await expect(refused).rejects.toThrow("themes.updated_at");
   });

   it("refuses a store whose declared column changed type", async () => {
      const db = await store();
      await migrate(db);
      await db.run("ALTER TABLE themes ALTER COLUMN payload TYPE VARCHAR");
      await expect(migrate(db)).rejects.toThrow("themes.payload");
   });

   it("refuses a store missing a declared table", async () => {
      const db = await store();
      await migrate(db);
      await db.run("DROP TABLE themes");
      await expect(migrate(db)).rejects.toThrow("themes (table missing)");
   });

   it("logs, and does not refuse, a recorded migration whose checksum differs", async () => {
      const db = await store();
      await migrate(db);
      await db.run(
         `UPDATE ${LEDGER_TABLE} SET checksum = 'edited' WHERE version = 2`,
      );
      const error = spyOn(logger, "error");
      try {
         await migrate(db);
         expect(
            error.mock.calls.some(
               (call) =>
                  ((call as unknown[])[1] as { code?: string } | undefined)
                     ?.code === "store_migration_checksum_mismatch",
            ),
         ).toBe(true);
      } finally {
         error.mockRestore();
      }
   });
});

describe("--init", () => {
   it("drops every table but the retrieval caches, the relics included, and re-records the ledger", async () => {
      const db = await store();
      await initializeSchema(db);
      await db.run(
         `INSERT INTO environments VALUES ('e', 'e', '/e', NULL, NULL, now(), now())`,
      );
      await db.run(
         `INSERT INTO catalog_edges VALUES ('e', 'p', 'k', 'a', 'b', '/')`,
      );
      // A relic no release declares any more: a hand-kept drop list missed these.
      await db.run("CREATE TABLE build_manifests (id VARCHAR)");

      await initializeSchema(db, true);

      expect(await db.all("SELECT * FROM environments")).toEqual([]);
      expect(await db.all("SELECT * FROM catalog_edges")).toHaveLength(1);
      expect(
         await db.all(
            "SELECT 1 FROM duckdb_tables() WHERE table_name = 'build_manifests'",
         ),
      ).toEqual([]);
      expect(await readLedger(db)).toHaveLength(MIGRATIONS.length);
      for (const table of RETRIEVAL_CACHE_TABLES) {
         expect(
            await db.all("SELECT 1 FROM duckdb_tables() WHERE table_name = ?", [
               table,
            ]),
         ).toHaveLength(1);
      }
   });
});

/**
 * Each shipped migration's checksum. A migration that has shipped in a
 * release is never edited (docs/migrations.md): a store that recorded it
 * would disagree with this build's copy. A new migration adds its line here.
 */
const SHIPPED_CHECKSUMS: Record<number, string> = {
   1: "0d2d0b2f2647a453e6345b3285a6df4b49e90ec2fd27b64b09c6169664c17b65",
   2: "a36d571934a206ac2fda28d784c616d647f934bc9bc4fde4b669334c9c2570b1",
   3: "76a77881d74927803713e18041367da3fb22b7137596434dd217fc1823b0c0f9",
   4: "472798d6addd901843b6f25160290d5bbd611b9d6632473269448beb28076767",
   5: "e7e54b29186528acbf1f189a76aab029216db186ad1cd5c40209cece858e7f70",
   6: "4ed70167492c42eefd2c596e8252751a82c8c153fa063e99b7646056bde66862",
   7: "83cc1beee133fe5188167098ccc053d2396093f417010243b9142f46c145462d",
   8: "c08c5900a95734b23353f13ac81eaedd168236d9103e2b79a469e3bb6c17f3ef",
   9: "62f0054ba30c2e6161d5337655304e1bf63f6f6edf4f5a42bf028718262a5d50",
   10: "b671ca91e8801216476e4558ab2a83f62b2053047dccb963533563ab24f545cc",
   11: "204ed03f9cb2b4b7d04d50460d449d77713c66522314aa226f9068cee337ada2",
   12: "f8d1a24389c4ea2d099dcf93c8a26513959ba13d313fb9a5bdf5dceec07e0b8e",
   13: "35d4279148cba603560ef4715db98533fc1be1e6d1149e4dc7900b220b467e25",
   14: "051167de96a05725274844f5cba58a316e4e38a652d547e03cfb8ca1d117d8f3",
   15: "06df819c1384eaa768b0c58c6a382be642af1bf3655a8d1852a4f76349181b2d",
   16: "42197b1ee08d12a84a9de73246ca207f0ffb49ff9628774475cde48a1ebe9754",
   17: "86f4bfeadbb5f1afcbc806a1358f960263ac1daca149672e67886e821f3836d8",
   18: "3a8a67dd6b1c616ad65fa04522a8343cf6c91729fe3a277e2ba40993c00dca1d",
   19: "dfc303cd8bf438e55e14c95e0fbecfeaeb8661db4da668ece8381fe7ed9b0e7f",
};

describe("shipped migrations", () => {
   it("are unchanged", () => {
      for (const migration of MIGRATIONS) {
         const pinned = SHIPPED_CHECKSUMS[migration.id];
         expect([migration.id, migrationChecksum(migration)]).toEqual([
            migration.id,
            pinned,
         ]);
      }
   });
});
