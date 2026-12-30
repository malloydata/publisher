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
import { sweepOrphanSecrets } from "../secrets";
import { MIGRATIONS } from "./index";
import { MIGRATION_CHECKSUMS, MIGRATION_PREVIOUS_CHECKSUMS } from "./checksums";
import {
   checksumsModule,
   fileChecksums,
   mergeChecksums,
} from "./file_checksums";
import {
   type Migration,
   migrationChecksum,
   migrationLabel,
   migrationPreviousChecksums,
} from "./migration";
import {
   LEDGER_TABLE,
   migrate,
   readLedger,
   StoreMigrationChangedError,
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
      // 0001 to 0019 are the schema's history up to 0.18.10, the last release
      // before the ledger; migrations after it are new changes.
      expect(MIGRATIONS[18]?.name).toBe("versions_restore_status");
      expect(MIGRATIONS.slice(0, 19).map((m) => m.id)).toEqual(
         Array.from({ length: 19 }, (_, i) => i + 1),
      );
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

/** Columns 0043 and 0045 drop, as `table.column`. */
const DROPPED_COLUMNS = [
   "packages.metadata",
   "packages.manifest_path",
   "version_contracts.contracts_malloy",
   "versions.git_commit_sha",
   "versions.host_owned",
];

/** Tables a migration drops on purpose, by the release whose store holds the old form. */
function droppedOnPurpose(release: string, table: string): boolean {
   const v = release.split(".").map(Number);
   const before = (a: number, b: number, c: number) =>
      v[0] < a || (v[0] === a && (v[1] < b || (v[1] === b && v[2] < c)));
   if (before(0, 0, 196)) return true; // 0001: the projects schema
   if (RETIRED_TABLES.includes(table)) return true; // 0042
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
            const table = key.split(/[.#]/)[0];
            const gone =
               DROPPED_COLUMNS.includes(key) || RETIRED_TABLES.includes(table);
            expect([key, after[key] ?? "gone"]).toEqual([
               key,
               gone ? "gone" : value,
            ]);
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
            // Every column the release had keeps its value, but the ones
            // 0043 and 0045 drop, and the one cleared by design: an
            // environment's row carries no API-shaped JSON (migration 0024).
            for (const [column, value] of Object.entries(rows[0] ?? {})) {
               const key = `${table}.${column}`;
               if (DROPPED_COLUMNS.includes(key)) {
                  expect(now[0]).not.toHaveProperty(column);
                  continue;
               }
               expect([table, column, now[0][column]]).toEqual([
                  table,
                  column,
                  key === "environments.metadata" ? null : value,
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
      ).toEqual(
         // A rewritten migration records its original checksum (runner.ts).
         MIGRATIONS.map((m) => [
            m.id,
            m.name,
            migrationPreviousChecksums(m)[0] ?? migrationChecksum(m),
         ]),
      );
      // 0046 marks 0041, so that 0.30.x and older refuse the store.
      expect(
         ledger
            .filter((row) => !row.compatible_with_prior)
            .map((row) => row.version),
      ).toEqual([41]);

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
      // A spec's own migration has no line in checksums.ts.
      const checksumOf = (m: Migration) =>
         m.id === flaky.id ? "flaky" : migrationChecksum(m);
      await expect(
         migrate(db, [...MIGRATIONS, flaky], checksumOf),
      ).rejects.toThrow("injected failure");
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
      expect(
         (await migrate(db, [...MIGRATIONS, flaky], checksumOf)).applied,
      ).toEqual([migrationLabel(flaky)]);
   });

   it("refuses ids out of order", async () => {
      const db = await store();
      await expect(migrate(db, [MIGRATIONS[1], MIGRATIONS[0]])).rejects.toThrow(
         "ids run 1, 2, 3",
      );
   });
});

describe("what a boot logs", () => {
   function infoLines(spy: { mock: { calls: unknown[][] } }): string[] {
      return spy.mock.calls.map((call) => String(call[0]));
   }

   it("logs each migration at info, and a summary, on a fresh store", async () => {
      const db = await store();
      const info = spyOn(logger, "info");
      try {
         await migrate(db);
         const lines = infoLines(info);
         expect(lines).toContain(
            "publisher.db: applied migration 0001_drop_projects_schema",
         );
         expect(lines).toContain(
            `publisher.db: applied ${MIGRATIONS.length} migration(s), 0001_drop_projects_schema to ${migrationLabel(MIGRATIONS.at(-1)!)}`,
         );
      } finally {
         info.mockRestore();
      }
   });

   it("logs the first boot of a store from before the ledger as adopting it, not as applying", async () => {
      const db = await store();
      await seedEra(db, "0.18.9");
      const info = spyOn(logger, "info");
      try {
         await migrate(db);
         const lines = infoLines(info);
         expect(lines).toContain(
            "publisher.db: ran migration 0016_versions_host_owned against a store from before the ledger, and recorded it",
         );
         expect(
            lines.some((l) =>
               l.startsWith(
                  `publisher.db has no migration ledger (written by 0.18.10 or earlier): ran 0001_drop_projects_schema to ${migrationLabel(MIGRATIONS.at(-1)!)}`,
               ),
            ),
         ).toBe(true);
         expect(lines.some((l) => l.startsWith("publisher.db: applied"))).toBe(
            false,
         );
      } finally {
         info.mockRestore();
      }
   });

   it("ends every boot with one completion line, and a later boot applies nothing", async () => {
      const db = await store();
      const first = spyOn(logger, "info");
      try {
         await migrate(db);
         expect(infoLines(first).at(-1)).toBe(
            `publisher.db: migrations complete, schema verified at ${migrationLabel(MIGRATIONS.at(-1)!)} (${MIGRATIONS.length} recorded, ${MIGRATIONS.length} applied this boot)`,
         );
      } finally {
         first.mockRestore();
      }
      const later = spyOn(logger, "info");
      try {
         await migrate(db);
         expect(infoLines(later)).toEqual([
            `publisher.db: migrations complete, schema verified at ${migrationLabel(MIGRATIONS.at(-1)!)} (${MIGRATIONS.length} recorded, none applied this boot)`,
         ]);
      } finally {
         later.mockRestore();
      }
   });
});

describe("a store a newer release migrated", () => {
   /** The label of a migration one past this release's last. */
   const FUTURE_LABEL = migrationLabel({
      id: MIGRATIONS.length + 1,
      name: "from_the_future",
   });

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
      await expect(refused).rejects.toThrow(FUTURE_LABEL);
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
      expect(result.newer).toEqual([FUTURE_LABEL]);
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
});

/** One row in `table`, of the sample values for its columns. */
async function seedOneRow(db: DuckDBConnection, table: string): Promise<void> {
   const cols = await db.all<{ column_name: string; data_type: string }>(
      `SELECT column_name, data_type FROM duckdb_columns()
       WHERE table_name = ? AND database_name = current_database()
       ORDER BY column_index`,
      [table],
   );
   await db.run(
      `INSERT INTO "${table}" (${cols.map((c) => `"${c.column_name}"`).join(", ")})
       VALUES (${cols.map((c) => (c.data_type.endsWith("[]") ? `?::${c.data_type}` : "?")).join(", ")})`,
      cols.map((c) => sample(c.data_type)),
   );
}

async function rowCount(db: DuckDBConnection, table: string): Promise<number> {
   const [row] = await db.all<{ n: number }>(
      `SELECT CAST(count(*) AS INTEGER) AS n FROM ${table}`,
   );
   return row.n;
}

const RETIRED_BY_0033 = [
   "entity_embeddings",
   "entity_keyphrases",
   "incremental_ledger",
];
const RETIRED_BY_0035 = ["catalog_nodes", "catalog_edges", "dimension_values"];
const RETIRED_TABLES = [...RETIRED_BY_0033, ...RETIRED_BY_0035];

describe("0033: the retired tables", () => {
   it("empties them, and keeps them, so the release before still opens the store", async () => {
      const db = await store();
      await migrate(db, MIGRATIONS.slice(0, 32));
      for (const table of RETIRED_BY_0033) await seedOneRow(db, table);
      expect((await migrate(db, MIGRATIONS.slice(0, 33))).applied).toEqual([
         "0033_empty_retired_tables",
      ]);
      for (const table of RETIRED_BY_0033) {
         expect([table, await rowCount(db, table)]).toEqual([table, 0]);
      }
      // The release before 0033 declares the tables, so they must stay.
      expect((await migrate(db, MIGRATIONS.slice(0, 32))).applied).toEqual([]);
   });

   it("skips a retired table the store no longer holds", async () => {
      const db = await store();
      await migrate(db, MIGRATIONS.slice(0, 32));
      await db.run("DROP TABLE entity_keyphrases");
      expect((await migrate(db)).applied).toContain(
         "0033_empty_retired_tables",
      );
   });
});

describe("0035: the catalog and value copies retired in 0.29.0", () => {
   // Every migration before 0035, and through it: later migrations are not
   // this block's concern.
   const at = MIGRATIONS.findIndex((m) => m.id === 35);
   const before0035 = MIGRATIONS.slice(0, at);
   const through0035 = MIGRATIONS.slice(0, at + 1);

   it("empties them, and keeps them, so a 0.28.x rollback still opens the store", async () => {
      const db = await store();
      await migrate(db, before0035);
      for (const table of RETIRED_BY_0035) await seedOneRow(db, table);
      expect((await migrate(db, through0035)).applied).toEqual([
         "0035_empty_retrieval_copies",
      ]);
      for (const table of RETIRED_BY_0035) {
         expect([table, await rowCount(db, table)]).toEqual([table, 0]);
      }
      // 0.28.x declares the tables and writes them again: they must stay.
      expect((await migrate(db, MIGRATIONS.slice(0, 33))).applied).toEqual([]);
      for (const table of RETIRED_BY_0035) await seedOneRow(db, table);
      // And the store a 0.28.x rollback wrote to opens here again.
      expect((await migrate(db, through0035)).applied).toEqual([]);
   });

   it("skips a table the store no longer holds", async () => {
      const db = await store();
      await migrate(db, before0035);
      await db.run("DROP TABLE catalog_edges");
      expect((await migrate(db)).applied).toContain(
         "0035_empty_retrieval_copies",
      );
   });
});

describe("the stored generation marks", () => {
   // Found by name, so the block holds when the migration is renumbered.
   const at = MIGRATIONS.findIndex((m) => m.name === "stored_generation_marks");
   const before = MIGRATIONS.slice(0, at);
   const through = MIGRATIONS.slice(0, at + 1);

   it("adds the table, which the release before opens the store with", async () => {
      const db = await store();
      await migrate(db, before);
      expect((await migrate(db, through)).applied).toEqual([
         migrationLabel(MIGRATIONS[at]),
      ]);
      await db.run(
         "INSERT INTO stored_generation_marks VALUES ('e', 'p', 'a', 3, now())",
      );
      // A release that knows no such migration still opens the store.
      expect((await migrate(db, before)).applied).toEqual([]);
   });
});

describe("materialization_target_started_at: a target's start", () => {
   // Found by name, so the block holds when the migration is renumbered.
   const at = MIGRATIONS.findIndex(
      (m) => m.name === "materialization_target_started_at",
   );
   const before = MIGRATIONS.slice(0, at);
   const through = MIGRATIONS.slice(0, at + 1);

   it("adds started_at, null on the rows the release before wrote, and the release before still opens the store", async () => {
      const db = await store();
      await migrate(db, before);
      await db.run(
         `INSERT INTO materialization_targets
            (materialization_id, source_entity_id, environment_id, kind, address, physical_name, phase, updated_at)
          VALUES ('r1', 'a', 'e1', 'stored', 'a', 't_a', 'building', '2030-01-01T00:00:00Z')`,
      );
      expect((await migrate(db, through)).applied).toEqual([
         migrationLabel(MIGRATIONS[at]),
      ]);
      const rows = await db.all<{ started_at: unknown }>(
         "SELECT started_at FROM materialization_targets",
      );
      expect(rows).toEqual([{ started_at: null }]);
      expect((await migrate(db, before)).applied).toEqual([]);
   });
});

describe("schema_claims: the owner of a pipeline's schema", () => {
   // Found by name, so the block holds when the migration is renumbered.
   const at = MIGRATIONS.findIndex((m) => m.name === "schema_claims");
   const before = MIGRATIONS.slice(0, at);
   const through = MIGRATIONS.slice(0, at + 1);

   it("adds the table to a store with data, and the release before still opens the store and deletes its environments", async () => {
      const db = await store();
      await migrate(db, before);
      await db.run(
         "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES ('e', 'env', '/tmp/env', now(), now())",
      );
      expect((await migrate(db, through)).applied).toEqual([
         migrationLabel(MIGRATIONS[at]),
      ]);
      await db.run("INSERT INTO schema_claims VALUES ('c', 's', 'e', 'p')");
      expect((await migrate(db, before)).applied).toEqual([]);
      // That release knows no such table, so its delete leaves the row.
      await db.run("DELETE FROM environments WHERE id = 'e'");
      expect((await migrate(db, through)).applied).toEqual([]);
   });
});

describe("0048 and 0049: credentials, and the syncs they replace", () => {
   const at = MIGRATIONS.findIndex((m) => m.name === "credentials");
   const beforeCredentials = MIGRATIONS.slice(0, at);

   const seedSync = (db: DuckDBConnection, environment: string) =>
      db.run(
         "INSERT INTO syncs (environment_id, name, source, package_name, settings, secret_ref, created_at, updated_at) VALUES (?, 'old', 'builtin:url', 'shop', '{}', 'syncs/e/old', now(), now())",
         [environment],
      );
   const seedSecret = (db: DuckDBConnection, ref: string) =>
      db.run(
         "INSERT INTO secrets (ref, ciphertext, key_id, created_at, updated_at) VALUES (?, '{}', NULL, now(), now())",
         [ref],
      );
   const refs = async (db: DuckDBConnection) =>
      (
         await db.all<{ ref: string }>("SELECT ref FROM secrets ORDER BY ref")
      ).map((row) => row.ref);

   it("adds `credentials`, and removes every environment's syncs with their secrets, leaving a connection's secret and the row of no environment", async () => {
      const db = await store();
      await migrate(db, beforeCredentials);
      await db.run(
         "INSERT INTO environments (id, name, path, created_at, updated_at) VALUES ('e', 'env', '/x', now(), now())",
      );
      await seedSync(db, "e");
      await seedSync(db, "no-such-environment");
      await seedSecret(db, "syncs/e/old");
      // Left by a delete after a rollback: no sync row names it.
      await seedSecret(db, "syncs/e/orphan");
      await seedSecret(db, "connections/kept");

      expect((await migrate(db)).applied).toEqual([
         "0048_credentials",
         "0049_empty_syncs",
      ]);

      expect(await db.all("SELECT environment_id FROM syncs")).toEqual([
         { environment_id: "no-such-environment" },
      ]);
      expect(await rowCount(db, "credentials")).toBe(0);
      expect(await refs(db)).toEqual(["connections/kept"]);
      // The release before declares `syncs`, and opens the store.
      expect((await migrate(db, beforeCredentials)).applied).toEqual([]);
   });

   it("opens a store that a later release dropped `syncs` from, and keeps its bindings", async () => {
      const db = await store();
      await initializeSchema(db);
      await sweepOrphanSecrets(db);
      await db.run(
         "INSERT INTO version_bindings (environment_id, package_name, version_id, content_hash, manifest_path, manifest_digest, binding) VALUES ('e', 'p', '1.0.0', 'c', 'm', 'd', 'b')",
      );
      await seedSecret(db, "connections/orphan");
      await db.run("DROP TABLE syncs");

      await initializeSchema(db);
      await sweepOrphanSecrets(db);
      expect(await rowCount(db, "version_bindings")).toBe(1);
      expect(await refs(db)).toEqual([]);
   });
});

describe("a migration changed after a store applied it", () => {
   it("refuses the store with PUBLISHER_STORE_MIGRATION_CHANGED before applying anything, naming it", async () => {
      const db = await store();
      await migrate(db);
      // As a store that applied 0001-0018, then 0002 edited and pinned anew.
      await db.run(
         `UPDATE ${LEDGER_TABLE} SET checksum = 'edited-elsewhere' WHERE version = 2`,
      );
      await db.run(`DELETE FROM ${LEDGER_TABLE} WHERE version = 19`);
      const refused = migrate(db);
      await expect(refused).rejects.toBeInstanceOf(StoreMigrationChangedError);
      await expect(refused).rejects.toThrow(
         "0002_environments_packages_connections with checksum edited-elsew",
      );
      // 0019 was not applied: the refusal comes before every migration.
      expect((await readLedger(db)).map((r) => r.version)).not.toContain(19);
   });

   it("refuses a store that recorded a migration under another name", async () => {
      const db = await store();
      await migrate(db);
      await db.run(
         `UPDATE ${LEDGER_TABLE} SET name = 'renamed' WHERE version = 5`,
      );
      await expect(migrate(db)).rejects.toThrow(
         "0005_renamed, which this release names 0005_themes",
      );
   });

   it("refuses on every boot until the store changes: nothing is rewritten", async () => {
      const db = await store();
      await migrate(db);
      await db.run(
         `UPDATE ${LEDGER_TABLE} SET checksum = 'edited-elsewhere' WHERE version = 2`,
      );
      await expect(migrate(db)).rejects.toBeInstanceOf(
         StoreMigrationChangedError,
      );
      await expect(migrate(db)).rejects.toBeInstanceOf(
         StoreMigrationChangedError,
      );
   });
});

describe("--init", () => {
   it("clears drift in a kept retrieval cache table: the table is dropped and recreated", async () => {
      const db = await store();
      await initializeSchema(db);
      // As a newer release might leave it: one column fewer.
      await db.run("DROP TABLE dimension_value_reads");
      await db.run(`CREATE TABLE dimension_value_reads (
         environment_name VARCHAR NOT NULL, package_name VARCHAR NOT NULL,
         dimension_key VARCHAR NOT NULL, givens VARCHAR NOT NULL,
         read_key VARCHAR NOT NULL, truncated BOOLEAN NOT NULL,
         read_values VARCHAR NOT NULL,
         PRIMARY KEY (environment_name, package_name, dimension_key, givens))`);
      await expect(initializeSchema(db)).rejects.toThrow(
         "dimension_value_reads.read_at",
      );
      await initializeSchema(db, true);
      const columns = await db.all<{ column_name: string }>(
         "SELECT column_name FROM duckdb_columns() WHERE table_name = 'dimension_value_reads'",
      );
      expect(columns.map((c) => c.column_name)).toContain("read_at");
      // And a normal boot after it is no longer refused.
      await initializeSchema(db);
   });

   it("keeps a retrieval cache table whose shape matches, with its rows", async () => {
      const db = await store();
      await initializeSchema(db);
      await db.run(
         `INSERT INTO dimension_value_reads VALUES ('e', 'p', 's.d', '', 'k', FALSE, '[]', now())`,
      );
      await initializeSchema(db, true);
      expect(await db.all("SELECT * FROM dimension_value_reads")).toHaveLength(
         1,
      );
   });

   it("drops every table but the retrieval caches, the relics included, and re-records the ledger", async () => {
      const db = await store();
      await initializeSchema(db);
      await db.run(
         `INSERT INTO environments (id, name, path, description, metadata, created_at, updated_at) VALUES ('e', 'e', '/e', NULL, NULL, now(), now())`,
      );
      await db.run(
         `INSERT INTO dimension_value_reads VALUES ('e', 'p', 's.d', '', 'k', FALSE, '[]', now())`,
      );
      // A relic no release declares any more: a hand-kept drop list missed these.
      await db.run("CREATE TABLE build_manifests (id VARCHAR)");

      await initializeSchema(db, true);

      expect(await db.all("SELECT * FROM environments")).toEqual([]);
      expect(await db.all("SELECT * FROM dimension_value_reads")).toHaveLength(
         1,
      );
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

describe("a migration rewritten after it shipped", () => {
   // As a store that applied 0002 from an earlier copy of its file, which this
   // release lists as an accepted earlier checksum.
   const EARLIER = "checksum-of-an-earlier-copy";
   // Beside the migrations' own lists, so a store that recorded another
   // rewritten migration's original checksum still opens.
   const earlierOf2 = (m: Migration): readonly string[] =>
      m.id === 2 ? [EARLIER] : migrationPreviousChecksums(m);

   it("opens a store that recorded an accepted earlier copy, keeps the checksum it recorded, and logs it at debug, since every store holds the original", async () => {
      const db = await store();
      await migrate(db);
      await db.run(
         `UPDATE ${LEDGER_TABLE} SET checksum = ? WHERE version = 2`,
         [EARLIER],
      );
      const debug = spyOn(logger, "debug");
      try {
         await migrate(db, MIGRATIONS, migrationChecksum, earlierOf2);
         const accepted = (debug.mock.calls as unknown[][]).find(
            (call) =>
               (call[1] as { code?: string } | undefined)?.code ===
               "store_migration_earlier_copy",
         );
         expect(accepted).toBeDefined();
         expect(JSON.stringify(accepted)).toContain(
            "0002_environments_packages_connections",
         );
      } finally {
         debug.mockRestore();
      }
      // Not restamped: the release before this one still recognizes the row.
      const row = (await readLedger(db)).find((r) => r.version === 2);
      expect(row?.checksum).toBe(EARLIER);
   });

   it("records a rewritten migration's original checksum on a store that applies it for the first time, so the release before can still open that store", async () => {
      const db = await store();
      await migrate(db, MIGRATIONS, migrationChecksum, earlierOf2);
      const row = (await readLedger(db)).find((r) => r.version === 2);
      expect(row?.checksum).toBe(EARLIER);
      // The release before knows 0002 only by its original checksum.
      // It knows each migration by its original checksum, 0002's included.
      const releaseBefore = (m: Migration) =>
         m.id === 2
            ? EARLIER
            : (migrationPreviousChecksums(m)[0] ?? migrationChecksum(m));
      await expect(
         migrate(db, MIGRATIONS, releaseBefore, () => []),
      ).resolves.toBeDefined();
   });

   it("still refuses a checksum that is neither the current one nor a listed earlier one", async () => {
      const db = await store();
      await migrate(db);
      await db.run(
         `UPDATE ${LEDGER_TABLE} SET checksum = 'edited-elsewhere' WHERE version = 2`,
      );
      const refused = await migrate(
         db,
         MIGRATIONS,
         migrationChecksum,
         earlierOf2,
      ).catch((e: unknown) => e);
      expect(refused).toBeInstanceOf(StoreMigrationChangedError);
      // The repair it names is the original, what every store records, not
      // the rewritten copy's checksum.
      expect((refused as Error).message).toContain(
         `this release records ${EARLIER}`,
      );
   });

   it("accepts an earlier checksum only for the migration that lists it", async () => {
      const db = await store();
      await migrate(db);
      await db.run(
         `UPDATE ${LEDGER_TABLE} SET checksum = ? WHERE version = 5`,
         [EARLIER],
      );
      await expect(
         migrate(db, MIGRATIONS, migrationChecksum, earlierOf2),
      ).rejects.toThrow("0005_themes with checksum " + EARLIER);
   });
});

describe("checksums.ts", () => {
   it("holds every migration file's checksum: a new migration adds its line with `bun run generate-migration-checksums`, and a recorded one never changes", () => {
      expect(MIGRATION_CHECKSUMS).toEqual(fileChecksums());
   });

   it("lists earlier checksums only for known migrations, each different from that migration's current checksum", () => {
      for (const [label, earlier] of Object.entries(
         MIGRATION_PREVIOUS_CHECKSUMS,
      )) {
         expect(MIGRATION_CHECKSUMS[label]).toBeDefined();
         expect(earlier).not.toContain(MIGRATION_CHECKSUMS[label]);
      }
   });

   it("names exactly the migrations index.ts lists", () => {
      expect(Object.keys(MIGRATION_CHECKSUMS)).toEqual(
         MIGRATIONS.map((m) => migrationLabel(m)),
      );
   });
});

describe("the checksum generator", () => {
   const recorded = { "0001_a": "a1", "0002_b": "b1" };

   it("adds a new migration and leaves the recorded ones as they are", () => {
      const m = mergeChecksums(recorded, {
         "0001_a": "a1",
         "0002_b": "b1",
         "0003_c": "c1",
      });
      expect(m.merged).toEqual({
         "0001_a": "a1",
         "0002_b": "b1",
         "0003_c": "c1",
      });
      expect(m.added).toEqual(["0003_c"]);
      expect([m.changed, m.removed, m.rewritten]).toEqual([[], [], []]);
   });

   it("never moves a recorded checksum whose file changed, and reports it", () => {
      const m = mergeChecksums(recorded, { "0001_a": "a2", "0002_b": "b1" });
      expect(m.merged["0001_a"]).toBe("a1");
      expect(m.changed).toEqual(["0001_a"]);
   });

   it("replaces a recorded checksum only when the migration is named in --rewrite", () => {
      const m = mergeChecksums(
         recorded,
         { "0001_a": "a2", "0002_b": "b1" },
         new Set(["0001_a"]),
      );
      expect(m.merged["0001_a"]).toBe("a2");
      expect(m.rewritten).toEqual(["0001_a"]);
      expect(m.changed).toEqual([]);
   });

   it("moves a shipped migration's recorded checksum into its earlier list when it is named in --accept-previous", () => {
      const m = mergeChecksums(
         recorded,
         { "0001_a": "a2", "0002_b": "b1" },
         new Set(),
         { acceptPrevious: new Set(["0001_a"]), previous: {} },
      );
      expect(m.merged["0001_a"]).toBe("a2");
      expect(m.previous).toEqual({ "0001_a": ["a1"] });
      expect(m.accepted).toEqual(["0001_a"]);
      expect(m.changed).toEqual([]);
   });

   it("refuses a migration named in both --rewrite and --accept-previous, since the two keep different checksums", () => {
      expect(() =>
         mergeChecksums(
            recorded,
            { "0001_a": "a2", "0002_b": "b1" },
            new Set(["0001_a"]),
            { acceptPrevious: new Set(["0001_a"]) },
         ),
      ).toThrow("0001_a");
   });

   it("keeps the earlier checksums already listed for a migration and adds the one it replaces", () => {
      const m = mergeChecksums(
         recorded,
         { "0001_a": "a2", "0002_b": "b1" },
         new Set(),
         {
            acceptPrevious: new Set(["0001_a"]),
            previous: { "0001_a": ["a0"] },
         },
      );
      expect(m.previous).toEqual({ "0001_a": ["a0", "a1"] });
   });

   it("writes each migration's earlier checksums into the module, and leaves out an empty list", () => {
      const text = checksumsModule(
         { "0001_a": "a2", "0002_b": "b1" },
         { "0001_a": ["a0", "a1"], "0002_b": [] },
      );
      expect(text).toContain(
         'export const MIGRATION_PREVIOUS_CHECKSUMS: Readonly<\n   Record<string, readonly string[]>\n> = {\n   "0001_a": [\n      "a0",\n      "a1",\n   ],\n};',
      );
      expect(text).not.toContain('"0002_b": [');
   });

   it("carries the earlier lists of migrations it does not touch", () => {
      const m = mergeChecksums(recorded, recorded, new Set(), {
         previous: { "0002_b": ["b0"] },
      });
      expect(m.previous).toEqual({ "0002_b": ["b0"] });
   });

   it("keeps, and reports, a recorded migration whose file is gone", () => {
      const m = mergeChecksums(recorded, { "0001_a": "a1" });
      expect(m.merged["0002_b"]).toBe("b1");
      expect(m.removed).toEqual(["0002_b"]);
   });
});
