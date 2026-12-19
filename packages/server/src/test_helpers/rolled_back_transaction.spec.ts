// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { withRolledBackTransaction } from "./rolled_back_transaction";

function recorder(failOn?: string) {
   const statements: string[] = [];
   const run = async (sql: string) => {
      statements.push(sql);
      if (sql === failOn) throw new Error(`${sql} failed`);
   };
   return { statements, run };
}

describe("withRolledBackTransaction", () => {
   it("rolls back when the body returns", async () => {
      const { statements, run } = recorder();
      expect(await withRolledBackTransaction(run, async () => 7)).toBe(7);
      expect(statements).toEqual(["BEGIN TRANSACTION", "ROLLBACK"]);
   });

   it("rolls back when the body throws, and rethrows", async () => {
      const { statements, run } = recorder();
      await expect(
         withRolledBackTransaction(run, async () => {
            throw new Error("body");
         }),
      ).rejects.toThrow("body");
      expect(statements).toEqual(["BEGIN TRANSACTION", "ROLLBACK"]);
   });

   it("commits when asked, and rolls back after a failed COMMIT", async () => {
      const ok = recorder();
      await withRolledBackTransaction(ok.run, async () => 1, { commit: true });
      expect(ok.statements).toEqual(["BEGIN TRANSACTION", "COMMIT"]);

      const failed = recorder("COMMIT");
      await expect(
         withRolledBackTransaction(failed.run, async () => 1, {
            commit: true,
         }),
      ).rejects.toThrow("COMMIT failed");
      expect(failed.statements).toEqual([
         "BEGIN TRANSACTION",
         "COMMIT",
         "ROLLBACK",
      ]);
   });

   it("swallows a failed ROLLBACK, which leaves no transaction open", async () => {
      const { run } = recorder("ROLLBACK");
      expect(await withRolledBackTransaction(run, async () => 2)).toBe(2);
   });
});

/**
 * A ratchet on bare BEGINs in specs and test helpers: a spec that BEGINs on a
 * connection it opened and closes it without ending the transaction aborts
 * the test process on DuckDB 1.5.x once a Postgres-backed catalog's session
 * dies (src/service/duckdb/duckdb_open_transaction.ts), and a LATER spec in that
 * process is the one that fails. New code uses withRolledBackTransaction.
 * Each count may only go down; lower it here when a file sheds one. A BEGIN
 * passed as the first of several statements counts too.
 */
const BARE_BEGIN =
   /(?:\.(?:run|runSQL|runAndReadAll|query|exec)|\brun)\(\s*["'`](?:begin(?: transaction)?|start transaction);?["'`]\s*[,)]/gi;

const KNOWN: Record<string, number> = {
   // Build sessions, whose dispose() rolls back first.
   "src/service/materialization/run/materialization_build_session.spec.ts": 7,
   "src/service/materialization/run/extract_delta.spec.ts": 1,
   // Fixtures that leave a transaction open on purpose, in a child process.
   "src/test_helpers/fatal_session_fixture.ts": 2,
   "src/test_helpers/open_transaction_close_fixture.ts": 1,
   // Older specs: adopt withRolledBackTransaction when touched.
   "src/service/admin/catalog_admin.spec.ts": 1,
   "src/service/connections/connection.spec.ts": 1,
   "src/service/duckdb/duckdb_hard_close.spec.ts": 1,
   "src/service/extracts/extract_malloy_sql.spec.ts": 1,
   "src/service/materialization/run/extract_build.spec.ts": 3,
   "src/service/materialization/run/reclaim_extract_generations.spec.ts": 1,
   // A node-postgres client holding a lock: Postgres, not DuckDB.
   // The reset spec leaves a Postgres transaction open on purpose for the
   // driver's reset to roll back: a node-postgres session, not DuckDB.
   "src/service/sessions/postgres_sessions.spec.ts": 2,
   "src/service/extracts/describe_extract_postgres.spec.ts": 1,
   "src/service/extracts/storage_rewrite_binding.spec.ts": 2,
   "src/service/materialization/domain/extract_snapshots.spec.ts": 1,
   "src/service/materialization/run/destination_session_lockdown.spec.ts": 2,
   "tests/integration/admin_catalogs/ducklake_commit_conflict.integration.spec.ts": 4,
};

const SERVER = path.resolve(import.meta.dir, "../..");
/** The helper's own BEGIN is the sanctioned one. */
const HELPER = path.join(import.meta.dir, "rolled_back_transaction.ts");

function scanned(dir: string, out: string[] = []): string[] {
   for (const entry of readdirSync(dir, { withFileTypes: true })) {
      if (entry.name === "node_modules") continue;
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) scanned(full, out);
      else if (full === HELPER) continue;
      else if (
         entry.name.endsWith(".spec.ts") ||
         (full.includes(`${path.sep}test_helpers${path.sep}`) &&
            entry.name.endsWith(".ts"))
      ) {
         out.push(full);
      }
   }
   return out;
}

describe("bare BEGINs in specs", () => {
   it("count a BEGIN alone and a BEGIN first of several statements", () => {
      const count = (code: string) => code.match(BARE_BEGIN)?.length ?? 0;
      // Built from parts, so this file's own source does not match the scan below.
      const begin = "BEGIN";
      expect(count(`await conn.run("${begin}")`)).toBe(1);
      expect(
         count(
            `await lake.query(\n  "${begin} TRANSACTION",\n  "INSERT 1",\n  "COMMIT",\n)`,
         ),
      ).toBe(1);
      expect(count(`await conn.run("${begin}; INSERT 1; COMMIT")`)).toBe(0);
   });

   it("only go down: new code uses withRolledBackTransaction", () => {
      const found: Record<string, number> = {};
      for (const dir of ["src", "tests"]) {
         for (const file of scanned(path.join(SERVER, dir))) {
            const hits = readFileSync(file, "utf8").match(BARE_BEGIN)?.length;
            if (hits) {
               found[path.relative(SERVER, file).split(path.sep).join("/")] =
                  hits;
            }
         }
      }
      expect(
         found,
         "A count rose or a new file BEGINs bare: wrap the transaction in withRolledBackTransaction. A count fell: lower it in KNOWN.",
      ).toEqual(KNOWN);
   });
});
