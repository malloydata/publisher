// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only crash holds for crash_matrix_store_writes.integration.spec.ts,
 * preloaded into a server process the spec starts from source (`bun --preload
 * <this> src/boot/server.ts`), as crash_matrix/hold_preload.ts is for the main
 * matrix. Production code is untouched.
 *
 * It names the store writes of a run's claim and commit, of a bind, and the
 * warehouse statement of a drop and of a clean-up. Each is a step, named when
 * it has returned:
 *
 * - `run-created`: a run's row is written, and holds its package's slot;
 * - `run-claimed`: the run recorded the tables it writes (`writesTables`);
 * - `run-rows-ready`: the run is `MANIFEST_ROWS_READY`, with its manifest;
 * - `run-file-ready`: the run is `MANIFEST_FILE_READY`: committed;
 * - `version-bound`: a host's bind wrote the version's row;
 * - `binding-kept`: the version's binding row is written;
 * - `table-dropped:<name>`: a `DROP TABLE` of `<name>` returned, on DuckDB or
 *   Postgres.
 *
 * `CRASH_HOLD_AT` names one step, or the start of one (`table-dropped:sw_x_`
 * holds at the first table dropped whose name starts so). Once
 * `<CRASH_ARM_FILE>` exists, the first time the step is passed the process
 * prints `CRASH_HELD <step>` and that call never resolves; the spec then
 * SIGKILLs it. `CRASH_TRACE=1` also prints `CRASH_STEP <step>` for every step
 * passed while armed, held or not, which is how to find the steps of an
 * operation.
 */

import fs from "fs";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { MaterializationRepository } from "../../../src/storage/duckdb/MaterializationRepository";
import { VersionBindingRepository } from "../../../src/storage/duckdb/VersionBindingRepository";
import { VersionRepository } from "../../../src/storage/duckdb/VersionRepository";

const point = process.env.CRASH_HOLD_AT ?? "";
const armFile = process.env.CRASH_ARM_FILE;
const trace = process.env.CRASH_TRACE === "1";
const never = new Promise<never>(() => {});
let held = false;

function armed(): boolean {
   return armFile !== undefined && fs.existsSync(armFile);
}

/** A step was passed: hold here when it is the one named. */
function passed(step: string): Promise<never> | undefined {
   if (!armed()) return undefined;
   if (trace) process.stderr.write(`CRASH_STEP ${step}\n`);
   if (held || point === "" || !step.startsWith(point)) return undefined;
   held = true;
   process.stderr.write(`CRASH_HELD ${point}\n`);
   return never;
}

type AnyMethod = (...args: never[]) => Promise<unknown>;

/** Replace `target[name]` with a wrapper that names a step once it returned. */
function after<T extends object, K extends keyof T & string>(
   target: T,
   name: K,
   step: (args: unknown[], result: unknown) => string | undefined,
): void {
   const original = target[name] as unknown as AnyMethod;
   (target as Record<string, unknown>)[name] = async function (
      this: unknown,
      ...args: unknown[]
   ) {
      const result = await original.apply(this, args as never[]);
      const at = step(args, result);
      if (at !== undefined) await passed(at);
      return result;
   };
}

interface RunWrite {
   status?: string;
   metadata?: Record<string, unknown> | null;
}

/** The step a write of a run's row is, from what it wrote. */
function runStep(write: RunWrite | undefined, result: unknown) {
   if (result === null || write === undefined) return undefined;
   if (write.status === "MANIFEST_ROWS_READY") return "run-rows-ready";
   if (write.status === "MANIFEST_FILE_READY") return "run-file-ready";
   if (write.status !== undefined) return undefined;
   return Array.isArray(write.metadata?.writesTables)
      ? "run-claimed"
      : undefined;
}

if (point !== "" || trace) {
   const runs = MaterializationRepository.prototype;
   after(runs, "create", (args) =>
      args[2] === undefined || args[2] === "PENDING"
         ? "run-created"
         : undefined,
   );
   after(runs, "update", (args, result) =>
      runStep(args[1] as RunWrite, result),
   );
   after(runs, "updateFrom", (args, result) =>
      runStep(args[1] as RunWrite, result),
   );
   after(VersionRepository.prototype, "bindVersion", (_args, result) =>
      result === undefined ? undefined : "version-bound",
   );
   after(
      VersionBindingRepository.prototype,
      "putVersionBinding",
      (_args, result) => (result === true ? "binding-kept" : undefined),
   );
   const dropped = /^DROP TABLE (?:IF EXISTS )?(?:"[^"]+"\.)*"([^"]+)"/i;
   for (const proto of [
      Object.getPrototypeOf(DuckDBConnection.prototype),
      PostgresConnection.prototype,
   ] as { runSQL: (sql: string, options?: unknown) => Promise<unknown> }[]) {
      after(proto, "runSQL", (args) => {
         const table = dropped.exec(String(args[0]).trim())?.[1];
         return table === undefined ? undefined : `table-dropped:${table}`;
      });
   }
   process.stderr.write(`CRASH_HOLD armed for ${point || "(trace only)"}\n`);
}
