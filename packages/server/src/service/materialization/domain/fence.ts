// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The host's fence (docs/design/server-domain.md §1.6): an epoch a
 * host that runs several workers sends with a run
 * (`buildInstructions.fence`), so a worker it has since replaced cannot
 * overwrite what the newer one wrote. Opt-in: a run without one checks,
 * writes and echoes nothing, exactly as before.
 *
 * Publisher cannot see across workers, so each check compares the run's
 * epoch with the newest recorded in state the workers share:
 *
 * - an extract's generation claim compares it with the epochs its address's
 *   tagged commits carry, inside the DuckLake transaction
 *   (run/extract_catalog.ts `claimGeneration`), and tags its own commit;
 * - an in-place write on Postgres or DuckDB (a delta, the swap of a full
 *   refresh onto the serving name) raises the table's row in the schema's
 *   fence table, in the write's own transaction, and fails it when the row
 *   holds a newer epoch ({@link fenceStatements});
 * - a stored table on any other warehouse is not checked: it relies on the
 *   fresh generation (K-E).
 *
 * The run echoes its epoch in `metadata.fence`, so the host can refuse to
 * commit or advance a ledger from a run whose epoch is stale. A run of a
 * release without the fence echoes none, which is how a host tells its
 * fence was not read.
 *
 * Pure: SQL builders, the request parse and the run's ambient epoch.
 */

import { AsyncLocalStorage } from "node:async_hooks";
import { capabilitiesOf } from "./dialect";

/**
 * The table, one per schema that holds a fenced in-place table, recording the
 * newest epoch that wrote each table: `(table_name, fence)`.
 */
export const FENCE_TABLE = "publisher_fences";

/**
 * The text a fence statement fails with when the table's recorded epoch is
 * newer than the run's: what tells that failure from any other.
 */
export const FENCE_STALE_MARKER = "publisher_fence_stale";

/** The run metadata key that echoes the run's epoch (`metadata.fence`). */
export const FENCE_KEY = "fence";

/** Whether `value` is an epoch: an integer of 1 or more. */
export const isFence = (value: unknown): value is number =>
   typeof value === "number" && Number.isSafeInteger(value) && value >= 1;

/**
 * The fence a run's `buildInstructions` carries: undefined when absent or
 * null; an error message for anything else that is not an epoch.
 */
export function parseFence(
   raw: unknown,
): { fence?: number } | { error: string } {
   if (raw === undefined || raw === null) return {};
   if (!isFence(raw)) {
      return {
         error: "buildInstructions.fence must be an integer of 1 or more",
      };
   }
   return { fence: raw };
}

const ambient = new AsyncLocalStorage<number>();

/** Run `work` as a run fenced at `fence`; undefined runs it unfenced. */
export function withRunFence<T>(
   fence: number | undefined,
   work: () => Promise<T>,
): Promise<T> {
   // Unfenced clears an outer run's epoch, so nothing started from inside a
   // fenced run's context inherits it.
   return fence === undefined ? ambient.exit(work) : ambient.run(fence, work);
}

/** The epoch of the run this code is building for, or undefined. */
export function runFence(): number | undefined {
   return ambient.getStore();
}

/** Whether `dialect`'s in-place writes are fenced: the ones that commit them atomically. */
export function fencesInPlace(dialect: string): boolean {
   return capabilitiesOf(dialect).inPlaceFence !== undefined;
}

/**
 * The statement that makes the fence table at `quotedFenceTable`, when it is
 * not there. Keyed on Postgres; DuckDB's has no key, since a DuckLake table
 * takes no constraint, and its row is inserted only when missing.
 */
export function fenceTableSql(
   dialect: string,
   quotedFenceTable: string,
): string {
   const key =
      capabilitiesOf(dialect).inPlaceFence === "keyed" ? " PRIMARY KEY" : "";
   return `CREATE TABLE IF NOT EXISTS ${quotedFenceTable} (table_name VARCHAR${key}, fence BIGINT NOT NULL)`;
}

/**
 * The statements, run inside an in-place write's transaction before it
 * writes, that record `fence` as the newest epoch to write `table` (its
 * name as the manifest gives it) and fail the transaction, with
 * {@link FENCE_STALE_MARKER}, when the row already holds a newer one. The
 * UPDATE takes the row's lock until the transaction ends, so of two
 * workers' writes to one table the second waits, and on Postgres reads the
 * first's committed epoch (DuckDB refuses the second as a conflict). An
 * equal epoch is the same owner, and passes.
 *
 * `passesUnless` is the dialect's runtime error (warehouse_sql.ts), which
 * Postgres and DuckDB both have; undefined on a dialect not fenced in place.
 */
export function fenceStatements(args: {
   dialect: string;
   quotedFenceTable: string;
   table: string;
   fence: number;
   passesUnless: (failing: string, message: string) => string | undefined;
}): string[] | undefined {
   const { dialect, quotedFenceTable, table, fence } = args;
   if (!fencesInPlace(dialect) || !isFence(fence)) return undefined;
   const guard = args.passesUnless(`fence > ${fence}`, FENCE_STALE_MARKER);
   if (guard === undefined) return undefined;
   const name = `'${table.replace(/'/g, "''")}'`;
   return [
      capabilitiesOf(dialect).inPlaceFence === "keyed"
         ? `INSERT INTO ${quotedFenceTable} (table_name, fence) VALUES (${name}, 0) ON CONFLICT (table_name) DO NOTHING`
         : `INSERT INTO ${quotedFenceTable} (table_name, fence) SELECT ${name}, 0 WHERE NOT EXISTS (SELECT 1 FROM ${quotedFenceTable} WHERE table_name = ${name})`,
      `UPDATE ${quotedFenceTable} SET fence = ${fence} WHERE table_name = ${name} AND ${guard}`,
   ];
}

/** Whether `err` is an in-place write a fence statement failed: a newer epoch wrote the table. */
export function isFenceStaleFailure(err: unknown): boolean {
   const text =
      err instanceof Error
         ? err.message
         : typeof err === "string"
           ? err
           : undefined;
   return text !== undefined && text.includes(FENCE_STALE_MARKER);
}

/**
 * The newest epoch among an address's tagged commits, or undefined when
 * none carries one.
 */
export function newestFence(
   tagged: readonly { fence?: number }[],
): number | undefined {
   let newest: number | undefined;
   for (const t of tagged) {
      if (isFence(t.fence) && (newest === undefined || t.fence > newest)) {
         newest = t.fence;
      }
   }
   return newest;
}
