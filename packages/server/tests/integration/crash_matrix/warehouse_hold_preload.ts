// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only crash holds for crash_matrix_warehouse.integration.spec.ts, the
 * crash matrix's rows on a real BigQuery or Snowflake. Preloaded into a
 * server process the spec starts from source (`bun --preload <this>
 * src/boot/server.ts`), as crash_matrix/hold_preload.ts is for the DuckDB
 * matrix. Production code is untouched.
 *
 * The seam is the warehouse driver's `runSQL` (BigQuery's and Snowflake's
 * Malloy connections; Publisher's own Snowflake class calls through to it),
 * where the statement text says which point a build has reached, plus the
 * run's target record for a point between statements. `CRASH_HOLD_AT` names
 * one point; once `<CRASH_ARM_FILE>` exists, the first time a run reaches it
 * the process prints `CRASH_HELD <point>`:
 *
 * - `statement:<marker>`: a `CREATE` whose text carries `<marker>` (in any
 *   case) has been
 *   sent to the warehouse; the call never resolves here, so the statement
 *   runs on in the warehouse. The spec waits until the warehouse lists it
 *   running under the run's tag, then SIGKILLs: an orphaned statement.
 * - `statement-print:<marker>`: the same, printed only; the call goes on, so
 *   the spec can stop the server with SIGTERM while the statement runs.
 * - `swap-aside:<table>`: the served `<table>` renamed aside to its run's
 *   backup (`<table>_o<11 hex>`), the new one not yet renamed in: the state
 *   a kill between the two renames of a non-transactional swap leaves. Held
 *   after the rename returns.
 * - `building:<table>`: a run's target at `<table>` (its last dotted part)
 *   recorded `building`, before its first statement.
 */

import fs from "fs";
import { BigQueryConnection } from "@malloydata/db-bigquery";
import { SnowflakeConnection } from "@malloydata/db-snowflake";
import { MaterializationTargetRepository } from "../../../src/storage/duckdb/MaterializationTargetRepository";

const point = process.env.CRASH_HOLD_AT ?? "";
const armFile = process.env.CRASH_ARM_FILE;
const never = new Promise<never>(() => {});
let held = false;

function armed(): boolean {
   return !held && armFile !== undefined && fs.existsSync(armFile);
}

function reach(at: string): boolean {
   if (at !== point || !armed()) return false;
   held = true;
   process.stderr.write(`CRASH_HELD ${at}\n`);
   return true;
}

/** A table name's last dotted part, unquoted, lower-cased. */
function leafOf(name: string): string {
   const parts = name.split(".");
   return parts[parts.length - 1].replace(/[`"]/g, "").toLowerCase();
}

type RunSQL = (sql: string, options?: unknown, ...rest: unknown[]) => unknown;

const [kind, arg = ""] = (() => {
   const at = point.indexOf(":");
   return at < 0 ? [point, ""] : [point.slice(0, at), point.slice(at + 1)];
})();

if (
   kind === "statement" ||
   kind === "statement-print" ||
   kind === "swap-aside"
) {
   // `<table>_o<11 hex>` as the rename's target, quoted or not, in any case.
   const aside = new RegExp(
      `RENAME\\s+TO\\s+[\`"]?(?:[\\w$]+[\`"]?\\.[\`"]?)*${arg}_o[0-9a-f]{11}[\`"]?\\s*;?\\s*$`,
      "i",
   );
   for (const proto of [
      BigQueryConnection.prototype,
      SnowflakeConnection.prototype,
   ] as unknown as { runSQL: RunSQL }[]) {
      const runSQL = proto.runSQL;
      proto.runSQL = async function (
         this: unknown,
         sql: string,
         ...rest: unknown[]
      ) {
         const text = sql.trim();
         const build =
            (kind === "statement" || kind === "statement-print") &&
            /^CREATE\b/i.test(text) &&
            text.toLowerCase().includes(arg.toLowerCase());
         if (build && reach(point)) {
            const sent = runSQL.call(this, sql, ...rest);
            if (kind === "statement-print") return sent;
            // The statement runs on in the warehouse; its caller never hears.
            (sent as Promise<unknown>).catch?.(() => undefined);
            return never;
         }
         const result = await runSQL.call(this, sql, ...rest);
         if (kind === "swap-aside" && aside.test(text) && reach(point)) {
            return never;
         }
         return result;
      };
   }
}

if (kind === "building") {
   const write = MaterializationTargetRepository.prototype.write;
   MaterializationTargetRepository.prototype.write = async function (
      this: MaterializationTargetRepository,
      ...args: Parameters<typeof write>
   ) {
      await write.apply(this, args);
      const [w] = args;
      if (
         w.phase === "building" &&
         leafOf(String(w.physicalTableName)) === arg.toLowerCase() &&
         reach(point)
      ) {
         await never;
      }
   };
}

if (point) process.stderr.write(`CRASH_HOLD armed for ${point}\n`);
