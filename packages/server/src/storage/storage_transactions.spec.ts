// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";

/**
 * Every DELETE in `storage/` runs inside `transaction()`, except the ones named
 * below. A DELETE outside one is a statement that is atomic on its own, but a
 * second statement added beside it (a child row, a ledger entry) would not be,
 * and a crash between the two leaves a half-deleted record that the next boot
 * reads back. Putting the DELETE on `tx` makes the second statement join the
 * first's commit by construction.
 *
 * A DELETE is inside a transaction when the call that carries it is made on
 * `tx` (the parameter `DuckDBConnection.transaction` hands its callback). One
 * on `this.db` or `db` is outside, and fails here unless it is in ALLOWED.
 *
 * ALLOWED is exact (a stale entry fails too, so it only shrinks). Each entry
 * is one statement that is the whole write, and says why that is enough. Add
 * to it only for the same reason; a delete beside another write goes on `tx`.
 *
 * Only DELETE is checked: an UPDATE or INSERT is one row's write, and the
 * multi-row ones that matter here are deletes. retrieval/ is outside this
 * scan (its own deletes are the subject of its transactional_writes.spec.ts).
 */

type Source = { file: string; text: string };

/** The ways a DELETE in `sources` runs outside a transaction, as `file :: statement`. */
export function bareDeletes(sources: Source[]): string[] {
   const found: string[] = [];
   for (const { file, text } of sources) {
      for (const match of text.matchAll(/DELETE\s+FROM\s+[^"`]*/g)) {
         const before = text.slice(0, match.index);
         const call = [
            ...before.matchAll(/([\w$.]+)\s*\.\s*(?:run|all|get)\s*\(/g),
         ].pop();
         const receiver = call?.[1].split(".").pop();
         if (receiver === "tx") continue;
         found.push(`${file} :: ${match[0].replace(/\s+/g, " ").trim()}`);
      }
   }
   return found.sort();
}

const ALLOWED: Array<{ delete: string; why: string }> = [
   // The child tables' own deletes. Each is one statement, and a parent's
   // cascade (deleteEnvironmentCascade, deletePackage) runs them on `tx`
   // instead; these are for a caller that removes only that table's rows.
   ...[
      // One version's contract row: a single statement, nothing to keep in step.
      "storage/duckdb/VersionContractRepository.ts :: DELETE FROM version_contracts WHERE ${KEY}",
      "storage/duckdb/VersionRepository.ts :: DELETE FROM versions WHERE environment_id = ?",
      "storage/duckdb/PackageRepository.ts :: DELETE FROM packages WHERE id = ?",
      "storage/duckdb/PackageRepository.ts :: DELETE FROM packages WHERE environment_id = ?",
   ].map((statement) => ({
      delete: statement,
      why: "a single statement that is the whole write; its multi-statement cascades run on tx",
   })),
   {
      // F5. DuckDB refuses to delete a row in the transaction that deleted the
      // rows referencing it (its foreign-key limitation), so the environment's
      // row goes after the cascade transaction commits. A crash between leaves
      // an empty environment, which deleting it again removes.
      delete:
         "storage/duckdb/EnvironmentRepository.ts :: DELETE FROM environments WHERE id = ?",
      why: "the environment-row delete DuckDB's foreign-key limitation forces outside the cascade transaction (F5)",
   },
   {
      // --init only: one delete per cache table, each independent and each
      // falling back to emptying that table, so one failing must not undo the
      // others. Rerunning it at the next --init finishes whatever a crash left.
      delete:
         "storage/duckdb/schema.ts :: DELETE FROM ${table} WHERE NOT ${keep}",
      why: "per-table, independent, idempotent clean-up at --init",
   },
   {
      delete: "storage/duckdb/schema.ts :: DELETE FROM ${table}",
      why: "the per-table fallback of the delete above",
   },
   // The derived store holds rows a build makes again, each on its own: a
   // delete is one statement, and nothing has to commit with it.
   ...[
      "storage/derived_store.ts :: DELETE FROM derived",
      "storage/derived_store.ts :: DELETE FROM derived WHERE ${OWNER}",
      "storage/derived_store.ts :: DELETE FROM derived WHERE ${OWNER} AND kind = ? AND key NOT IN (SELECT unnest(from_json(?::JSON, '[",
      "storage/derived_store.ts :: DELETE FROM derived WHERE (environment_name, package_name) NOT IN (${pairs.map(() =>",
      "storage/derived_store.ts :: DELETE FROM derived WHERE environment_name = ?",
   ].map((statement) => ({
      delete: statement,
      why: "a single statement over rows that a build makes again",
   })),
   // A row's secret goes on the transaction its caller hands in (`q`): the
   // one that writes or deletes the owning connection, destination or sync row.
   ...[
      "storage/secrets.ts :: DELETE FROM secrets WHERE ref IN (${marks})",
      "storage/secrets.ts :: DELETE FROM secrets WHERE ref IN (SELECT ? || ${ROW_ID_SQL[table]} FROM ${table} WHERE environment_id = ?)",
   ].map((statement) => ({
      delete: statement,
      why: "runs on the transaction that writes or deletes the row owning the secret",
   })),
   {
      // At open: the syncs of an environment the release before deleted alone.
      delete:
         "storage/secrets.ts :: DELETE FROM syncs WHERE environment_id <> ? AND environment_id NOT IN (SELECT id FROM environments)",
      why: "a single idempotent statement at open that removes the syncs of an environment a rollback deleted",
   },
   {
      // At open: one statement, idempotent, removing what a rollback's
      // deletes left; a crash before it runs leaves the next open to do it.
      delete:
         "storage/secrets.ts :: DELETE FROM secrets WHERE left(ref, ?) = ? AND ref NOT IN (SELECT ? || ${ROW_ID_SQL[table]} FROM ${table})",
      why: "a single idempotent statement at open that removes the secrets of rows a rollback deleted",
   },
];

const STORAGE_DIR = __dirname;

function storageSources(): Source[] {
   return fs
      .readdirSync(STORAGE_DIR, { recursive: true, encoding: "utf8" })
      .map((f) => f.split(path.sep).join("/"))
      .filter((f) => f.endsWith(".ts") && !f.endsWith(".spec.ts"))
      .sort()
      .map((f) => ({
         file: `storage/${f}`,
         text: fs.readFileSync(path.join(STORAGE_DIR, f), "utf8"),
      }));
}

describe("DELETE statements in storage/", () => {
   it("run inside transaction(), except the allow-listed single statements", () => {
      const allowed = ALLOWED.map((a) => a.delete).sort();
      const found = bareDeletes(storageSources());
      expect(found).toEqual(allowed);
   });

   it("every allow-list entry says why", () => {
      for (const entry of ALLOWED) expect(entry.why.length).toBeGreaterThan(10);
   });

   it("flags a DELETE planted outside a transaction, and not one on tx", () => {
      const planted = bareDeletes([
         {
            file: "storage/planted.ts",
            text: `
               async a() { await this.db.run("DELETE FROM widgets WHERE id = ?", [id]); }
               async b() { await this.db.transaction(async (tx) => { await tx.run(\`DELETE FROM gadgets WHERE id = ?\`, [id]); }); }
               async c() { await db.all("DELETE FROM gizmos WHERE id = ? RETURNING id", [id]); }
            `,
         },
      ]);
      expect(planted).toEqual([
         "storage/planted.ts :: DELETE FROM gizmos WHERE id = ? RETURNING id",
         "storage/planted.ts :: DELETE FROM widgets WHERE id = ?",
      ]);
   });
});
