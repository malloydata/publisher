// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// One real server, one server root, walked through what an operator meets:
// a fresh store, a restart, ledger rows deleted and edited by hand, the
// repairs docs/migrations.md gives, a ledger row from a newer release, and a
// drifted retrieval cache table cleared by --initialize-storage. After every
// step the server's answer (ready, or refused with readiness 503, liveness
// 200 and the reason in /api/v0/status) and the ledger are asserted, and the
// ledger is printed, so a failing run shows where the store stood.

import { afterAll, describe, expect, it, setDefaultTimeout } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DuckDBConnection } from "../../../src/storage/duckdb/DuckDBConnection";
import {
   MIGRATION_CHECKSUMS,
   MIGRATION_PREVIOUS_CHECKSUMS,
} from "../../../src/storage/migrations/checksums";
import { MIGRATIONS } from "../../../src/storage/migrations/index";
import { pollUntil, spawnServer } from "../../harness/spawn_server";

setDefaultTimeout(300_000);

const root = fs.mkdtempSync(path.join(os.tmpdir(), "ledger-scenarios-"));
const DB = path.join(root, "publisher.db");
afterAll(() => fs.rmSync(root, { recursive: true, force: true }));

interface Boot {
   ready: boolean;
   readiness: number;
   liveness: number;
   initError: string | null;
   log: string;
}

/** Start the server on the root, wait until it is ready or refused, read its health, stop it. */
async function boot(args: string[] = []): Promise<Boot> {
   const server = await spawnServer({
      serverRoot: root,
      args,
      // Pinned: each refusal case must refuse, whatever the shell exports.
      env: { LOG_LEVEL: "info", PUBLISHER_STORE_ON_UNUSABLE: "refuse" },
   });
   try {
      await pollUntil(
         () =>
            /PUBLISHER_READY|PUBLISHER_INIT_FAILED/.test(server.stderr()) ||
            server.exited(),
         120_000,
         100,
      );
      const base = `http://127.0.0.1:${server.restPort}`;
      const readiness = (await fetch(`${base}/health/readiness`)).status;
      const liveness = (await fetch(`${base}/health/liveness`)).status;
      const status = (await (await fetch(`${base}/api/v0/status`)).json()) as {
         initError?: string;
      };
      return {
         ready: server.stderr().includes("PUBLISHER_READY"),
         readiness,
         liveness,
         initError: status.initError ?? null,
         log: server.output(),
      };
   } finally {
      await server.stop();
   }
}

interface Row {
   version: number;
   name: string;
   checksum: string;
   compatible_with_prior: boolean;
   applied_at: unknown;
}

/** The ledger, read with the server stopped, and printed. */
async function ledger(after: string): Promise<Row[]> {
   const db = new DuckDBConnection(DB);
   await db.initialize();
   try {
      const rows = await db.all<Row>(
         "SELECT version, name, checksum, compatible_with_prior, applied_at FROM schema_migrations ORDER BY version",
      );
      console.log(
         `ledger after ${after}:\n` +
            rows
               .map(
                  (r) =>
                     `  ${String(r.version).padStart(4, "0")} ${r.name.padEnd(34)} ${r.checksum.slice(0, 12).padEnd(12)} ${r.compatible_with_prior}`,
               )
               .join("\n"),
      );
      return rows;
   } finally {
      await db.close();
   }
}

/** A hand edit, as an operator makes it with the duckdb CLI, server stopped. */
async function sql(statement: string): Promise<void> {
   const db = new DuckDBConnection(DB);
   await db.initialize();
   try {
      await db.run(statement);
   } finally {
      await db.close();
   }
}

const label = (id: number) => {
   const m = MIGRATIONS[id - 1];
   return `${String(m.id).padStart(4, "0")}_${m.name}`;
};

/**
 * The ledger as this release records it: every migration, its checksum, or a
 * rewritten migration's original one (runner.ts).
 */
const expected = () =>
   MIGRATIONS.map((m) => [
      m.id,
      m.name,
      MIGRATION_PREVIOUS_CHECKSUMS[label(m.id)]?.[0] ??
         MIGRATION_CHECKSUMS[label(m.id)],
   ]);
const asRecorded = (rows: Row[]) =>
   rows.map((r) => [r.version, r.name, r.checksum]);

function expectRefused(b: Boot, code: string, detail: string): void {
   expect(b.ready).toBe(false);
   expect(b.readiness).toBe(503);
   expect(b.liveness).toBe(200);
   expect(b.initError).toContain(code);
   expect(b.initError).toContain(detail);
   expect(b.initError).toContain("To recover");
   expect(b.log).toContain("PUBLISHER_INIT_FAILED");
}

function expectReady(b: Boot, applied: string): void {
   expect([b.ready, b.readiness, b.initError]).toEqual([true, 200, null]);
   expect(b.log).toContain(
      `migrations complete, schema verified at ${label(MIGRATIONS.length)} (${MIGRATIONS.length} recorded, ${applied} applied this boot)`,
   );
}

describe("a store's ledger, through what an operator does to it", () => {
   it("walks a real server through fresh, restart, hand edits, repairs, a newer release's row, drift and --initialize-storage", async () => {
      // 1. Fresh: every migration applied and recorded.
      expectReady(await boot(), String(MIGRATIONS.length));
      const fresh = await ledger("fresh");
      expect(asRecorded(fresh)).toEqual(expected());

      // 2. Restart: the ledger is read, nothing is applied or rewritten.
      expectReady(await boot(), "none");
      expect(await ledger("restart")).toEqual(fresh);

      // 3. A ledger row deleted: that migration runs again (a no-op on this
      //    store) and is recorded again; nothing else is touched.
      await sql("DELETE FROM schema_migrations WHERE version = 19");
      expectReady(await boot(), "1");
      const rerun = await ledger("deleting row 19 and restarting");
      expect(asRecorded(rerun)).toEqual(expected());
      expect(rerun.slice(0, 18)).toEqual(fresh.slice(0, 18));

      // 4. A recorded migration renamed: refused, the store left as it was.
      await sql(
         "UPDATE schema_migrations SET name = 'renamed' WHERE version = 5",
      );
      expectRefused(
         await boot(),
         "PUBLISHER_STORE_MIGRATION_CHANGED",
         "0005_renamed, which this release names 0005_themes",
      );
      expect((await ledger("renaming row 5"))[4].name).toBe("renamed");

      // 5. Repaired by hand, as docs/migrations.md says: ready again.
      await sql(
         "UPDATE schema_migrations SET name = 'themes' WHERE version = 5",
      );
      expectReady(await boot(), "none");
      expect(asRecorded(await ledger("repairing row 5"))).toEqual(expected());

      // 6. A checksum edited by hand: refused, naming both checksums in full;
      //    the repair takes the expected one from the refusal itself.
      await sql(
         "UPDATE schema_migrations SET checksum = 'hand-edited' WHERE version = 2",
      );
      const edited = await boot();
      expectRefused(
         edited,
         "PUBLISHER_STORE_MIGRATION_CHANGED",
         `${label(2)} with checksum hand-edited, and this release's copy has ${MIGRATION_CHECKSUMS[label(2)]}`,
      );
      const fromMessage = /this release's copy has ([0-9a-f]{64})/.exec(
         edited.initError ?? "",
      )![1];
      await ledger("editing row 2's checksum");
      // Repaired as docs/migrations.md says: to the original checksum of a
      // migration rewritten since it shipped, otherwise the one the refusal
      // names, so the repair needs no restamp either way.
      const repaired =
         MIGRATION_PREVIOUS_CHECKSUMS[label(2)]?.[0] ?? fromMessage;
      await sql(
         `UPDATE schema_migrations SET checksum = '${repaired}' WHERE version = 2`,
      );
      expectReady(await boot(), "none");
      expect(asRecorded(await ledger("repairing row 2"))).toEqual(expected());

      // 7. A newer release's migration this one can still read: opened as is.
      const future = MIGRATIONS.length + 1;
      const futureLabel = `${String(future).padStart(4, "0")}_from_the_future`;
      await sql(
         `INSERT INTO schema_migrations VALUES (${future}, 'from_the_future', 'x', true, now())`,
      );
      const newer = await boot();
      expect([newer.ready, newer.readiness]).toEqual([true, 200]);
      expect(newer.log).toContain("migrated by a newer release");
      expect(newer.log).toContain(
         `schema verified at ${futureLabel} (${future} recorded, none applied this boot)`,
      );
      expect(
         await ledger("a newer release's compatible migration"),
      ).toHaveLength(future);

      // 8. The same migration marked incompatible: refused; removing it
      //    (rolling forward, in real life) makes the store usable again.
      await sql(
         `UPDATE schema_migrations SET compatible_with_prior = false WHERE version = ${future}`,
      );
      expectRefused(await boot(), "PUBLISHER_STORE_TOO_NEW", futureLabel);
      expect(await ledger("marking it incompatible")).toHaveLength(future);
      await sql(`DELETE FROM schema_migrations WHERE version = ${future}`);
      expectReady(await boot(), "none");
      expect(asRecorded(await ledger("removing it"))).toEqual(expected());

      // 9. A retrieval cache table with a different shape: refused; and
      //    --initialize-storage clears it (it drops the table, the ledger and
      //    the control tables, and runs every migration again).
      await sql(`DROP TABLE dimension_value_reads;
         CREATE TABLE dimension_value_reads (
            environment_name VARCHAR NOT NULL, package_name VARCHAR NOT NULL,
            dimension_key VARCHAR NOT NULL, givens VARCHAR NOT NULL,
            read_key VARCHAR NOT NULL, truncated BOOLEAN NOT NULL,
            read_values VARCHAR NOT NULL,
            PRIMARY KEY (environment_name, package_name, dimension_key, givens))`);
      expectRefused(
         await boot(),
         "PUBLISHER_STORE_SCHEMA_MISMATCH",
         "dimension_value_reads.read_at",
      );
      const init = await boot(["--initialize-storage"]);
      expectReady(init, String(MIGRATIONS.length));
      expect(init.log).toContain(
         "--init: dropping the retrieval cache table dimension_value_reads",
      );
      expect(asRecorded(await ledger("--initialize-storage"))).toEqual(
         expected(),
      );

      // 10. And a plain restart after all of it applies nothing.
      expectReady(await boot(), "none");
      expect(asRecorded(await ledger("the last restart"))).toEqual(expected());
   });
});
