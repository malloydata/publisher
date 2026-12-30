// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The plan's upgrade fixtures (publisher-v1.md, "Schema evolution"): the
// publisher.db a released server wrote, populated through its own API
// (tests/fixtures/stores/build), upgraded by another process, and read back.

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DuckDBConnection } from "../../../src/storage/duckdb/DuckDBConnection";
import { MIGRATIONS } from "../../../src/storage/migrations/index";
import { migrationLabel } from "../../../src/storage/migrations/migration";
import { readLedger } from "../../../src/storage/migrations/runner";

const FIXTURES = path.resolve(import.meta.dir, "../../fixtures/stores");
const CHILD = path.join(import.meta.dir, "migrate_child.ts");

/** 0.10.7: before native versions. 0.17.1: versioning on by default. 0.18.10: the last release before the ledger. */
const RELEASES = ["0.10.7", "0.17.1", "0.18.10"];

let dir: string;
beforeEach(() => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "store-upgrade-"));
});
afterEach(() => {
   fs.rmSync(dir, { recursive: true, force: true });
});

function unpack(release: string, name: string): string {
   const out = path.join(dir, name);
   fs.writeFileSync(
      out,
      Bun.gunzipSync(
         fs.readFileSync(path.join(FIXTURES, `publisher-${release}.db.gz`)),
      ),
   );
   return out;
}

type Rows = Map<string, Record<string, unknown>[]>;

async function readAll(dbPath: string): Promise<Rows> {
   const db = new DuckDBConnection(dbPath);
   await db.initialize();
   try {
      const rows: Rows = new Map();
      const tables = await db.all<{ table_name: string }>(
         `SELECT table_name FROM duckdb_tables()
          WHERE schema_name = 'main' AND database_name = current_database()
          ORDER BY table_name`,
      );
      for (const { table_name } of tables) {
         rows.set(
            table_name,
            await db.all(`SELECT * FROM "${table_name}" ORDER BY ALL`),
         );
      }
      return rows;
   } finally {
      await db.close();
   }
}

/** Run the child on `dbPath`; resolves with its stdout once it exits. */
async function child(dbPath: string, mode = ""): Promise<string> {
   const proc = Bun.spawn(["bun", CHILD, dbPath, mode], {
      stdout: "pipe",
      stderr: "pipe",
   });
   const [out, err, code] = await Promise.all([
      new Response(proc.stdout).text(),
      new Response(proc.stderr).text(),
      proc.exited,
   ]);
   if (code !== 0) throw new Error(`child exited ${code}: ${err}`);
   return out;
}

function migratedLine(out: string): { applied: string[]; newer: string[] } {
   const line = out.split("\n").find((l) => l.startsWith("MIGRATED "));
   if (!line) throw new Error(`no MIGRATED line in: ${out}`);
   return JSON.parse(line.slice("MIGRATED ".length));
}

/**
 * Tables a migration drops on purpose: the workload log store 0.13.0 to 0.18.7
 * kept (0018), and those nothing has read since 0.29.0 (0042).
 */
const DROPPED = new Set([
   "workload_log",
   "entity_embeddings",
   "entity_keyphrases",
   "incremental_ledger",
   "catalog_nodes",
   "catalog_edges",
   "dimension_values",
]);

/** Columns a migration drops on purpose (0043, 0045), as `table.column`. */
const DROPPED_COLUMNS = new Set([
   "packages.metadata",
   "packages.manifest_path",
   "version_contracts.contracts_malloy",
   "versions.git_commit_sha",
   "versions.host_owned",
]);

/**
 * 0.24.0: a release with the ledger. It recorded 0001, 0009, 0010, 0011 and
 * 0016 before they were rewritten to run on Postgres too, so its ledger holds
 * their earlier checksums.
 */
const LEDGER_RELEASE = "0.24.0";

/**
 * A row without the columns that go: the dropped ones, and
 * `environments.metadata`, which migration 0024 clears.
 */
const CLEARED = "environments.metadata";
function kept(
   table: string,
   row: Record<string, unknown>,
): Record<string, unknown> {
   return Object.fromEntries(
      Object.entries(row).filter(([column]) => {
         const key = `${table}.${column}`;
         return key !== CLEARED && !DROPPED_COLUMNS.has(key);
      }),
   );
}

/** The dropped columns are gone, and every environment's metadata is NULL. */
function expectCleared(after: Map<string, Record<string, unknown>[]>): void {
   for (const key of DROPPED_COLUMNS) {
      const [table, column] = key.split(".");
      for (const row of after.get(table) ?? []) {
         expect(row).not.toHaveProperty(column);
      }
   }
   expect(
      (after.get("environments") ?? []).filter((row) => row.metadata != null),
   ).toEqual([]);
}

describe("opening a store a release with the ledger wrote", () => {
   it(`${LEDGER_RELEASE}: opens with the checksums it recorded, applies only the migrations it lacks, keeps every row, and a third process applies nothing`, async () => {
      const before = await readAll(unpack(LEDGER_RELEASE, "before.db"));
      const store = unpack(LEDGER_RELEASE, "publisher.db");
      // Reached: the fixture holds what its release served.
      expect(before.get("environments")).toHaveLength(2);
      const recorded = new Set(
         (before.get("schema_migrations") ?? []).map((row) =>
            Number(row.version),
         ),
      );
      expect(recorded.size).toBeGreaterThan(0);

      const first = migratedLine(await child(store));
      expect(first.applied).toEqual(
         MIGRATIONS.filter((m) => !recorded.has(m.id)).map((m) =>
            migrationLabel(m),
         ),
      );

      // Every row it held is unchanged, the ledger's recorded checksums included.
      const after = await readAll(store);
      expectCleared(after);
      for (const [table, rows] of before) {
         if (DROPPED.has(table)) {
            expect([table, after.has(table)]).toEqual([table, false]);
            continue;
         }
         const now = after.get(table) ?? [];
         expect([table, now.length >= rows.length]).toEqual([table, true]);
         rows.forEach((row, i) => {
            for (const [column, value] of Object.entries(kept(table, row))) {
               expect([table, column, now[i][column]]).toEqual([
                  table,
                  column,
                  value,
               ]);
            }
         });
      }

      const second = migratedLine(await child(store));
      expect(second.applied).toEqual([]);
   });
});

describe("upgrading a store a released server wrote", () => {
   for (const release of RELEASES) {
      it(`${release}: another process migrates it in place, every row is kept, and a third process applies nothing`, async () => {
         const before = await readAll(unpack(release, "before.db"));
         const store = unpack(release, "publisher.db");
         // Reached: the fixture holds what its release served.
         expect(before.get("environments")).toHaveLength(2);
         expect(before.get("materializations")).toHaveLength(1);

         const first = migratedLine(await child(store));
         expect(first.applied).toHaveLength(MIGRATIONS.length);

         const after = await readAll(store);
         expectCleared(after);
         for (const [table, rows] of before) {
            if (DROPPED.has(table)) {
               expect([table, after.has(table)]).toEqual([table, false]);
               continue;
            }
            const now = after.get(table) ?? [];
            expect([table, now.length]).toEqual([table, rows.length]);
            rows.forEach((row, i) => {
               for (const [column, value] of Object.entries(kept(table, row))) {
                  expect([table, column, now[i][column]]).toEqual([
                     table,
                     column,
                     value,
                  ]);
               }
            });
         }

         const second = migratedLine(await child(store));
         expect(second.applied).toEqual([]);
      });
   }

   /** Run the child on `store` and SIGKILL it inside migration `id`. */
   async function killInside(store: string, id: number): Promise<void> {
      const proc = Bun.spawn(["bun", CHILD, store, `hold-at-${id}`], {
         stdout: "pipe",
         stderr: "pipe",
      });
      const reader = proc.stdout.getReader();
      let seen = "";
      while (!seen.includes(`HELD ${id}`)) {
         const { value, done } = await reader.read();
         // Reached, or failed: a child that exits before the hold never got there.
         if (done) throw new Error(`the child never reached the hold: ${seen}`);
         seen += new TextDecoder().decode(value);
      }
      proc.kill("SIGKILL");
      await proc.exited;
   }

   it("a SIGKILL inside each of 0042 to 0049 leaves the store at the one before it, and the next boot goes on", async () => {
      const store = unpack("0.24.0", "publisher.db");
      const before = await readAll(store);
      for (const id of [42, 43, 44, 45, 46, 47, 48, 49]) {
         await killInside(store, id);
         expect((await readAll(store)).get("schema_migrations")).toHaveLength(
            id - 1,
         );
      }
      await child(store);
      const after = await readAll(store);
      expectCleared(after);
      for (const table of ["environments", "packages", "versions"]) {
         const rows = before.get(table) ?? [];
         expect(rows.length).toBeGreaterThan(0);
         expect(after.get(table)).toHaveLength(rows.length);
         rows.forEach((row, i) =>
            expect(after.get(table)![i]).toMatchObject(kept(table, row)),
         );
      }
   });

   it("a SIGKILL inside a migration leaves the store at the migration before it, and the next boot finishes", async () => {
      const store = unpack("0.10.7", "publisher.db");
      const before = await readAll(store);
      await killInside(store, 16);

      const db = new DuckDBConnection(store);
      await db.initialize();
      try {
         expect((await readLedger(db)).map((r) => r.version)).toEqual(
            MIGRATIONS.slice(0, 15).map((m) => m.id),
         );
         // 0016's column was added inside the killed transaction, and is gone.
         const columns = await db.all<{ column_name: string }>(
            "SELECT column_name FROM duckdb_columns() WHERE table_name = 'versions'",
         );
         expect(columns.map((c) => c.column_name)).not.toContain("host_owned");
      } finally {
         await db.close();
      }

      const resumed = migratedLine(await child(store));
      expect(resumed.applied).toEqual(
         MIGRATIONS.slice(15).map(
            (m) => `${String(m.id).padStart(4, "0")}_${m.name}`,
         ),
      );
      const after = await readAll(store);
      expectCleared(after);
      // Every column the release had keeps its value; but the dropped ones.
      for (const table of ["environments", "packages", "connections"]) {
         const rows = before.get(table) ?? [];
         expect(after.get(table)).toHaveLength(rows.length);
         rows.forEach((row, i) =>
            expect(after.get(table)![i]).toMatchObject(kept(table, row)),
         );
      }
   });
});
