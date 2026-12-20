// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only crash holds for crash_matrix_resume.integration.spec.ts, preloaded
 * into a server process the spec starts from source (`bun --preload <this>
 * src/boot/server.ts`), as crash_matrix/hold_preload.ts is for the main matrix.
 * Production code is untouched.
 *
 * `CRASH_HOLD_AT` names one point. Once `<CRASH_ARM_FILE>` exists, the first
 * time the point is reached the process prints `CRASH_HELD <point>` and that
 * call never resolves; the spec then SIGKILLs it.
 *
 * - `building:<table>`: a run's target at `<table>` recorded `building`,
 *   before its first statement;
 * - `swapped:<table>`: a run's target at `<table>` recorded `swapped`, before
 *   anything after it (with `<table>` its last target: before the manifest);
 * - `swap-aside:<table>`: the served `<table>` renamed aside to its run's
 *   backup, the new one not yet renamed in. The swap renames aside on every
 *   dialect here, as on a warehouse whose DDL is not transactional;
 * - `resume-created`: a resume's run record written, before the interrupted
 *   run is marked resumed.
 *
 * `CRASH_RENAME_ASIDE=1` makes every swap rename aside (DuckDB and Postgres),
 * held or not.
 */

import fs from "fs";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { MaterializationRepository } from "../../../src/storage/duckdb/MaterializationRepository";
import { MaterializationTargetRepository } from "../../../src/storage/duckdb/MaterializationTargetRepository";

const point = process.env.CRASH_HOLD_AT ?? "";
const armFile = process.env.CRASH_ARM_FILE;
const never = new Promise<never>(() => {});
let held = false;

function armed(): boolean {
   return !held && armFile !== undefined && fs.existsSync(armFile);
}

function hold(at: string): Promise<never> | undefined {
   if (at !== point || !armed()) return undefined;
   held = true;
   process.stderr.write(`CRASH_HELD ${at}\n`);
   return never;
}

const SWAP_ASIDE = Symbol.for("publisher.swapRenamesAside");
type RunSQL = (sql: string, options?: unknown) => Promise<unknown>;

if (process.env.CRASH_RENAME_ASIDE || point.startsWith("swap-aside:")) {
   const duck = Object.getPrototypeOf(DuckDBConnection.prototype) as Record<
      symbol,
      unknown
   >;
   duck[SWAP_ASIDE] = true;
   (PostgresConnection.prototype as unknown as Record<symbol, unknown>)[
      SWAP_ASIDE
   ] = true;
}

if (point.startsWith("swap-aside:")) {
   const table = point.slice("swap-aside:".length);
   const aside = new RegExp(
      `^ALTER TABLE "${table}" RENAME TO "${table}_o[0-9a-f]{11}"$`,
   );
   for (const proto of [
      Object.getPrototypeOf(DuckDBConnection.prototype),
      PostgresConnection.prototype,
   ] as { runSQL: RunSQL }[]) {
      const runSQL = proto.runSQL;
      proto.runSQL = async function (
         this: unknown,
         sql: string,
         options?: unknown,
      ) {
         const result = await runSQL.call(this, sql, options);
         if (aside.test(sql.trim())) await hold(point);
         return result;
      };
   }
}

if (point.startsWith("building:") || point.startsWith("swapped:")) {
   const [phase, table] = point.split(":");
   const write = MaterializationTargetRepository.prototype.write;
   MaterializationTargetRepository.prototype.write = async function (
      this: MaterializationTargetRepository,
      ...args: Parameters<typeof write>
   ) {
      await write.apply(this, args);
      const [w] = args;
      if (w.phase === phase && w.physicalTableName === table) {
         await hold(point);
      }
   };
}

if (point === "resume-created") {
   const create = MaterializationRepository.prototype.create;
   MaterializationRepository.prototype.create = async function (
      this: MaterializationRepository,
      ...args: Parameters<typeof create>
   ) {
      const created = await create.apply(this, args);
      if (typeof args[3]?.resumeOf === "string") await hold(point);
      return created;
   };
}

if (point) process.stderr.write(`CRASH_HOLD armed for ${point}\n`);
