// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only crash hold for crash_matrix.integration.spec.ts. Preloaded into a
 * server process the spec starts from source (`bun --preload <this>
 * src/server.ts`); production code is untouched and nothing here loads in a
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
 * server with SIGTERM.
 *
 * Armed means `<CRASH_ARM_FILE>` exists: the spec creates it right before it
 * sends the request that must reach the boundary, so the requests it makes
 * while checking the previous boundary's recovery never stop here.
 */

import fs from "fs";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { VersionStore } from "../../../src/service/versions/version_store";
import { MaterializationRepository } from "../../../src/storage/duckdb/MaterializationRepository";
import { VersionRepository } from "../../../src/storage/duckdb/VersionRepository";
import { StorageManager } from "../../../src/storage/StorageManager";
import { RunLifecycle } from "../../../src/service/materialization/run/run_lifecycle";
import { MaterializationTargetRepository } from "../../../src/storage/duckdb/MaterializationTargetRepository";
import { backupNameOf } from "../../../src/service/materialization/run/build_table_names";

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

/** The server's own store, once open: what `run-mid-swap-aside` reads its target from. */
let store: StorageManager | undefined;
{
   const initialize = StorageManager.prototype.initialize;
   StorageManager.prototype.initialize = async function (
      this: StorageManager,
      ...args
   ) {
      await initialize.apply(this, args);
      // The one store the server opens, kept for the hold below.
      // eslint-disable-next-line @typescript-eslint/no-this-alias
      store = this;
   };
}

/**
 * The table whose repair cannot put its backup back, on every boot: the
 * runner that cut its swap short cannot repair it before another runner's
 * re-send arrives (`run-swap-cut-resend`).
 */
const failRestoreOf = process.env.CRASH_FAIL_RESTORE_TABLE;
if (failRestoreOf) {
   const common = Object.getPrototypeOf(DuckDBConnection.prototype) as {
      runSQL: (sql: string, options?: unknown) => Promise<unknown>;
   };
   const runSQL = common.runSQL;
   const restore = new RegExp(
      `^ALTER TABLE "${failRestoreOf}_o[0-9a-f]+" RENAME TO "${failRestoreOf}"$`,
   );
   common.runSQL = async function (
      this: unknown,
      sql: string,
      options?: unknown,
   ) {
      if (restore.test(sql.trim())) {
         throw new Error("the repair's restore is refused (crash matrix)");
      }
      return runSQL.call(this, sql, options);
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
      boundary === "run-mid-swap-aside" ||
      boundary === "run-swap-cut-resend"
   ) {
      const common = Object.getPrototypeOf(DuckDBConnection.prototype) as {
         runSQL: (sql: string, options?: unknown) => Promise<unknown>;
      };
      const runSQL = common.runSQL;
      common.runSQL = async function (
         this: unknown,
         sql: string,
         options?: unknown,
      ) {
         if (
            boundary === "run-sigterm" &&
            !held &&
            armFile &&
            fs.existsSync(armFile) &&
            /CREATE/i.test(sql) &&
            sql.includes(SIGTERM_BUILD_MARKER)
         ) {
            held = true;
            process.stderr.write(`CRASH_HELD ${boundary}\n`);
         }
         // DuckDB's swap is one transaction. Off Postgres and DuckDB it is
         // two renames; this is the state a kill between them leaves: the
         // served table moved aside to its backup name, the new one still
         // under its staging name, and nothing at the served name.
         if (
            boundary === "run-mid-swap-aside" &&
            !held &&
            armFile &&
            fs.existsSync(armFile) &&
            /RENAME TO\s+"?aside_t"?\s*;/i.test(sql)
         ) {
            const [row] = (await store!
               .getDuckDbConnection()
               .all(
                  "SELECT source_entity_id FROM materialization_targets WHERE physical_name = 'aside_t' AND phase = 'swapping'",
               )) as { source_entity_id: string }[];
            await runSQL.call(
               this,
               `ALTER TABLE "aside_t" RENAME TO "${backupNameOf("aside_t", row.source_entity_id)}"`,
               options,
            );
            await hold("run-mid-swap-aside");
         }
         // A two-rename swap cut after its second rename: the served table
         // moved aside to its backup name, the new one renamed in, and the
         // backup not yet dropped.
         const cut = /ALTER TABLE ("[^"]+") RENAME TO "cutres_t"\s*;/i.exec(
            sql,
         );
         if (
            boundary === "run-swap-cut-resend" &&
            !held &&
            armFile &&
            fs.existsSync(armFile) &&
            cut
         ) {
            const [row] = (await store!
               .getDuckDbConnection()
               .all(
                  "SELECT source_entity_id FROM materialization_targets WHERE physical_name = 'cutres_t' AND phase = 'swapping'",
               )) as { source_entity_id: string }[];
            await runSQL.call(
               this,
               `ALTER TABLE "cutres_t" RENAME TO "${backupNameOf("cutres_t", row.source_entity_id)}"`,
               options,
            );
            await runSQL.call(
               this,
               `ALTER TABLE ${cut[1]} RENAME TO "cutres_t"`,
               options,
            );
            await hold("run-swap-cut-resend");
         }
         const result = await runSQL.call(this, sql, options);
         if (/RENAME TO\s+"?between_a"?\s*;?/i.test(sql)) {
            await hold("run-between-targets");
         }
         return result;
      };
   }
   process.stderr.write(`CRASH_HOLD armed for ${boundary}\n`);
}
