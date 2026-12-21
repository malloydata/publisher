// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only crash hold for crash_matrix.integration.spec.ts. Preloaded into a
 * server process the spec starts from source (`bun --preload <this>
 * src/boot/server.ts`); production code is untouched and nothing here loads in a
 * server that is not started this way.
 *
 * It patches the method at one persistence boundary (the boundary named by
 * CRASH_HOLD_AT), and when the first call after the spec has armed it returns
 * it prints
 * `CRASH_HELD <boundary>` and never resolves. The spec waits for that line and
 * SIGKILLs the process, so the kill lands between two persistent writes
 * without a sleep. A hold that survives SIGKILL has to live in the process:
 * an in-process spy dies with it.
 *
 * Two run boundaries patch DuckDB's statements instead: `run-between-targets`
 * holds once a run has swapped its first target onto its name, and
 * `run-sigterm` prints its line as the run's build statement starts and
 * holds nothing, so the statement is still running when the spec stops the
 * server with SIGTERM. `run-interrupt` does the same, for the spec's Ctrl+C;
 * on Windows, where a child cannot be sent a signal it can catch, the preload
 * emits SIGBREAK itself once `<CRASH_INTERRUPT_FILE>` appears.
 *
 * Armed means `<CRASH_ARM_FILE>` exists: the spec creates it right before it
 * sends the request that must reach the boundary, so the requests it makes
 * while checking the previous boundary's recovery never stop here.
 */

import fs from "fs";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { VersionStore } from "../../../src/service/versions/version_store";
import { MaterializationRepository } from "../../../src/storage/duckdb/MaterializationRepository";
import { VersionRepository } from "../../../src/storage/duckdb/VersionRepository";
import { StorageManager } from "../../../src/storage/StorageManager";
import { RunLifecycle } from "../../../src/service/materialization/run/run_lifecycle";
import { MaterializationTargetRepository } from "../../../src/storage/duckdb/MaterializationTargetRepository";

/**
 * Packages to leave unversioned: `<environment>:<name>,<name>`. A package row
 * with no version rows is what an earlier release left, and no API makes one
 * now. The row is written through the server's own store, once it is open and
 * before any environment loads, because a second process that opens
 * `publisher.db` to write it breaks the store's indexes (a later DELETE of an
 * unrelated version row fails with a fatal "Failed to delete all rows from
 * index"). The spec lays down each package's folder first. A boot with no
 * environment row yet (the first) seeds nothing.
 */
const seed = process.env.CRASH_SEED_UNVERSIONED;
if (seed) {
   const [environment, names] = seed.split(":");
   const initialize = StorageManager.prototype.initialize;
   StorageManager.prototype.initialize = async function (
      this: StorageManager,
      ...args
   ) {
      await initialize.apply(this, args);
      const db = this.getDuckDbConnection();
      const row = await db.get<{ id: string }>(
         "SELECT id FROM environments WHERE name = ?",
         [environment],
      );
      if (!row) return;
      const now = new Date().toISOString();
      for (const name of names.split(",")) {
         await db.run(
            `INSERT INTO packages (id, environment_id, name, description, manifest_path, metadata, created_at, updated_at)
             SELECT ?, ?, ?, ?, '', '{}', ?, ?
             WHERE NOT EXISTS (SELECT 1 FROM packages WHERE environment_id = ? AND name = ?)`,
            [
               `seed-${name}`,
               row.id,
               name,
               "unversioned description",
               now,
               now,
               row.id,
               name,
            ],
         );
      }
   };
}

/**
 * Two runners on one Postgres warehouse (the `race` cases): each process
 * runs this preload with its own settings. `CRASH_RENAME_ASIDE` makes a
 * Postgres connection swap by renaming aside, as a warehouse whose DDL is
 * not transactional does (`SWAP_RENAMES_ASIDE`). `CRASH_HOLD_AT=race-cut`
 * holds a swap of a `race…_t` table after its second rename, before the
 * backup's drop; `CRASH_HOLD_AT=race-settle-parked` holds a settle of a
 * cut-short swap after it parks the table at a `race…_t` name under its
 * scratch name, before it renames the backup back. `CRASH_PAUSE_AT` names
 * the points a process stops at, printing `CRASH_HELD <point>`, until the
 * spec writes
 * `<CRASH_ARM_FILE>.release-<point>`:
 *
 * - `b-before-swap`: before the swap of `race1_t` moves it aside;
 * - `a-in-repair:<table>`: when a repair (or anything else) first probes a
 *   run's backup name beside `<table>`;
 * - `b-after-start-drop:<table>`: after a build's first `DROP` of
 *   `<table>`'s staging name.
 */
const pauses = new Set(
   (process.env.CRASH_PAUSE_AT ?? "").split(",").filter((p) => p !== ""),
);
if (process.env.CRASH_RENAME_ASIDE) {
   (PostgresConnection.prototype as unknown as Record<symbol, unknown>)[
      Symbol.for("publisher.swapRenamesAside")
   ] = true;
   const pg = PostgresConnection.prototype as unknown as {
      runSQL: (sql: string, options?: unknown) => Promise<unknown>;
   };
   const runSQL = pg.runSQL;
   const reached = new Set<string>();
   const pause = async (point: string) => {
      if (!pauses.has(point) || reached.has(point)) return;
      reached.add(point);
      process.stderr.write(`CRASH_HELD ${point}\n`);
      const release = `${process.env.CRASH_ARM_FILE}.release-${point}`;
      while (!fs.existsSync(release)) {
         await new Promise((resolve) => setTimeout(resolve, 50));
      }
   };
   pg.runSQL = async function (this: unknown, sql: string, options?: unknown) {
      const text = sql.trim();
      if (/^ALTER TABLE "race1_t" RENAME TO "race1_t_o[0-9a-f]+"$/.test(text)) {
         await pause("b-before-swap");
      }
      const probe =
         /^SELECT 1 FROM "(race\d_t)_o[0-9a-f]{11}" WHERE 1 = 0$/.exec(text);
      if (probe) await pause(`a-in-repair:${probe[1]}`);
      const result = await runSQL.call(this, sql, options);
      if (
         process.env.CRASH_HOLD_AT === "race-cut" &&
         process.env.CRASH_ARM_FILE &&
         fs.existsSync(process.env.CRASH_ARM_FILE) &&
         /^ALTER TABLE "(race\d_t)_[0-9a-f]{8}g[0-9a-z]{3}" RENAME TO "\1"$/.test(
            text,
         )
      ) {
         process.stderr.write("CRASH_HELD race-cut\n");
         return never;
      }
      if (
         process.env.CRASH_HOLD_AT === "race-settle-parked" &&
         process.env.CRASH_ARM_FILE &&
         fs.existsSync(process.env.CRASH_ARM_FILE) &&
         /^ALTER TABLE "(race\d_t)" RENAME TO "\1_r[0-9a-f]{11}"$/.test(text)
      ) {
         process.stderr.write("CRASH_HELD race-settle-parked\n");
         return never;
      }
      const drop =
         /^DROP TABLE IF EXISTS "(race\d_t)_[0-9a-f]{8}g[0-9a-z]{3}"$/.exec(
            text,
         );
      if (drop) await pause(`b-after-start-drop:${drop[1]}`);
      return result;
   };
}

const boundary = process.env.CRASH_HOLD_AT;
/** In the build statement of the `run-sigterm` package, which runs for minutes. */
const SIGTERM_BUILD_MARKER = "range(987654321987)";
const armFile = process.env.CRASH_ARM_FILE;
let held = false;
const never = new Promise<never>(() => {});

function hold(at: string): Promise<never> | undefined {
   if (held || at !== boundary) return undefined;
   if (!armFile || !fs.existsSync(armFile)) return undefined;
   held = true;
   process.stderr.write(`CRASH_HELD ${at}\n`);
   return never;
}

/** Replace `target[name]` with a wrapper that holds after it returns. */
function after<T extends object>(
   target: T,
   name: keyof T & string,
   at: string,
   when: (args: unknown[], result: unknown) => boolean = () => true,
): void {
   const original = target[name] as unknown as (...a: unknown[]) => unknown;
   (target as Record<string, unknown>)[name] = async function (
      this: unknown,
      ...args: unknown[]
   ) {
      const result = await original.apply(this, args);
      if (when(args, result)) await hold(at);
      return result;
   };
}

if (boundary) {
   // publish
   after(VersionStore.prototype, "stage", "publish-staged");
   after(VersionStore.prototype, "holdLegacy", "publish-legacy-held", (_a, r) =>
      Boolean(r),
   );
   after(
      VersionStore.prototype,
      "place",
      "publish-placed",
      (_a, r) => r === true,
   );
   after(VersionRepository.prototype, "commitPublish", "publish-committed");
   // The same point, for a package that had an unversioned tree held aside.
   after(
      VersionRepository.prototype,
      "commitPublish",
      "publish-committed-legacy",
   );
   after(VersionStore.prototype, "dropLegacy", "publish-legacy-dropped");
   // A further version published with a new package description: the
   // description is written by the commit, so the point after it is the
   // one that used to sit between the commit and a separate write (F11).
   after(
      VersionRepository.prototype,
      "commitPublish",
      "publish-before-description",
   );
   // delete
   after(VersionRepository.prototype, "delete", "delete-version-row");
   // The same point, for a package's last version: its version row and its
   // package row are deleted by that one transaction.
   after(VersionRepository.prototype, "delete", "delete-last-version-row");
   // After the package row is gone and before its folder is removed: the
   // delete that removed it with its last version, or the deferred removal a
   // publish in flight leaves to deletePackageIfNoVersions.
   after(
      VersionRepository.prototype,
      "delete",
      "delete-package-row",
      (_a, r) => (r as { packageRemoved?: boolean })?.packageRemoved === true,
   );
   after(
      VersionRepository.prototype,
      "deletePackageIfNoVersions",
      "delete-package-row",
      (_a, r) => r === true,
   );
   // run
   after(MaterializationRepository.prototype, "create", "run-pending");
   after(
      RunLifecycle.prototype,
      "transition",
      "run-rows-ready",
      (a) => a[1] === "MANIFEST_ROWS_READY",
   );
   // The same point, for a run that built into a file-backed DuckDB
   // connection, so what it wrote outlives the process.
   after(
      RunLifecycle.prototype,
      "transition",
      "run-rows-ready-file-db",
      (a) => a[1] === "MANIFEST_ROWS_READY",
   );
   after(
      RunLifecycle.prototype,
      "transition",
      "run-file-ready",
      (a) => a[1] === "MANIFEST_FILE_READY",
   );
   // The same write, for a `scope: package` version's run: it lands only
   // while the version is still latest (null when it is not).
   after(
      RunLifecycle.prototype,
      "transitionWhileLatest",
      "run-file-ready",
      (a, r) => a[1] === "MANIFEST_FILE_READY" && r !== null,
   );
   // A delta whose range and generation are recorded, held before its
   // script runs.
   after(
      MaterializationTargetRepository.prototype,
      "write",
      "run-delta-before-commit",
      (a) => {
         const write = a[0] as { phase?: string; deltaRange?: unknown };
         return write.phase === "building" && write.deltaRange !== undefined;
      },
   );
   // An extract generation written, and recorded so, before the run's
   // manifest commits.
   after(
      MaterializationTargetRepository.prototype,
      "write",
      "run-extract-before-manifest",
      (a) => {
         const write = a[0] as { phase?: string; kind?: string };
         return write.phase === "swapped" && write.kind === "extract";
      },
   );
   // A run of two targets, held once the first has been swapped onto its
   // served name and before the second is built.
   // A run whose build statement has started, which the spec then stops
   // with SIGTERM: printed, never held, so the statement runs until the
   // shutdown interrupts it.
   if (
      boundary === "run-between-targets" ||
      boundary === "run-sigterm" ||
      boundary === "run-interrupt" ||
      boundary === "run-mid-swap-aside"
   ) {
      const common = Object.getPrototypeOf(DuckDBConnection.prototype) as {
         runSQL: (sql: string, options?: unknown) => Promise<unknown>;
      };
      const runSQL = common.runSQL;
      if (boundary === "run-mid-swap-aside") {
         (common as unknown as Record<symbol, unknown>)[
            Symbol.for("publisher.swapRenamesAside")
         ] = true;
      }
      common.runSQL = async function (
         this: unknown,
         sql: string,
         options?: unknown,
      ) {
         if (
            (boundary === "run-sigterm" || boundary === "run-interrupt") &&
            !held &&
            armFile &&
            fs.existsSync(armFile) &&
            /CREATE/i.test(sql) &&
            sql.includes(SIGTERM_BUILD_MARKER)
         ) {
            held = true;
            process.stderr.write(`CRASH_HELD ${boundary}\n`);
         }
         const result = await runSQL.call(this, sql, options);
         // DuckDB swaps by two renames here (below), as a warehouse whose
         // DDL is not transactional does; this is the state a kill between
         // them leaves: the served table moved aside to the run's backup
         // name, the new one still under its staging name, and nothing at
         // the served name.
         if (
            boundary === "run-mid-swap-aside" &&
            !held &&
            armFile &&
            fs.existsSync(armFile) &&
            /^ALTER TABLE "aside_t" RENAME TO "aside_t_o[0-9a-f]{11}"$/.test(
               sql.trim(),
            )
         ) {
            await hold("run-mid-swap-aside");
         }
         if (/RENAME TO\s+"?between_a"?\s*;?/i.test(sql)) {
            await hold("run-between-targets");
         }
         return result;
      };
   }
   const interruptFile = process.env.CRASH_INTERRUPT_FILE;
   if (boundary === "run-interrupt" && interruptFile) {
      const poll = setInterval(() => {
         if (!fs.existsSync(interruptFile)) return;
         clearInterval(poll);
         fs.rmSync(interruptFile, { force: true });
         process.emit("SIGBREAK");
      }, 50);
      poll.unref();
   }
   process.stderr.write(`CRASH_HOLD armed for ${boundary}\n`);
}
