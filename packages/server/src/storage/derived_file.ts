// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Where the `derived` table lives (derived_store.ts): a DuckDB file of its own
 * beside `publisher.db`. Everything in it can be made again, so nothing that
 * happens to it stops a start, fails a probe or is repaired: a file that does
 * not open, or whose table has another shape, is deleted and made again, and
 * one found damaged while the server runs is left alone, marked for the next
 * start to delete, and replaced by a database in memory.
 *
 * {@link openDerivedPlace} is the one place that decides this. To keep the
 * table inside `publisher.db` instead, return a place whose `use` hands out
 * the records' own connection and whose `close` does nothing, and create the
 * table in a migration (DERIVED_TABLE); no caller changes.
 */

import * as fs from "fs";
import * as path from "path";
import { DUCKDB_FATAL_ERROR } from "../duckdb_fatal";
import { errorCodeOf } from "../error_code";
import { StoreUnrecoverableError } from "../errors";
import { logger } from "../logger";
import { lazyCounter } from "../telemetry";
import {
   damagedMarkOf,
   deleteDerivedFiles,
   derivedFileOf,
} from "./derived_file_names";
import { DuckDBConnection } from "./duckdb/DuckDBConnection";
import { heldByAnotherProcess, saysFileIsDamaged } from "./unusable_store";

/** The table: who a row belongs to, what it is, a hash of what it was made from. */
const DERIVED_TABLE = `CREATE TABLE IF NOT EXISTS derived (
   environment_name VARCHAR NOT NULL,
   package_name VARCHAR NOT NULL,
   kind VARCHAR NOT NULL,
   key VARCHAR NOT NULL,
   payload BLOB NOT NULL,
   written_at TIMESTAMP NOT NULL,
   PRIMARY KEY (environment_name, package_name, kind, key)
)`;

/** {@link DERIVED_TABLE} as DuckDB describes it. */
const DERIVED_SHAPE = JSON.stringify({
   columns: [
      ["environment_name", "VARCHAR", false],
      ["package_name", "VARCHAR", false],
      ["kind", "VARCHAR", false],
      ["key", "VARCHAR", false],
      ["payload", "BLOB", false],
      ["written_at", "TIMESTAMP", false],
   ],
   primaryKey: ["environment_name", "package_name", "kind", "key"],
});

/** Where the table is, as derived_store.ts sees it. */
export interface DerivedPlace {
   /**
    * Run `fn` on the database that holds the table. When the database turns
    * out to be damaged, `fn` runs once more on the empty one that takes its
    * place, so it must be safe to run again.
    */
   use<T>(fn: (db: DuckDBConnection) => Promise<T>): Promise<T>;
   close(): Promise<void>;
}

const faults = lazyCounter(
   "publisher_derived_store_faults_total",
   "Faults of the search index's file (publisher.db.derived), by fault. remade: it did not open, had another shape or was found damaged by the run before, and was deleted and made again. damaged: a statement found it damaged; the index is kept in memory until the next start makes the file again. unavailable: it could be neither opened nor made; the index is kept in memory. not_saved: rows could not be written (a full disk) and are made again by the next build.",
);

type DerivedFault = "remade" | "damaged" | "unavailable" | "not_saved";

export function countDerivedFault(fault: DerivedFault): void {
   faults().add(1, { fault });
}

/** The place of the `derived` table for the store whose records `records` holds. */
export function openDerivedPlace(
   records: DuckDBConnection,
): Promise<DerivedPlace> {
   return DerivedFile.open(derivedFileOf(records.path));
}

/** DuckDB's own words for a damaged file, or an error that ended the instance. */
function isDamage(error: unknown): boolean {
   if (error instanceof StoreUnrecoverableError) return true;
   if (!(error instanceof Error)) return false;
   return (
      saysFileIsDamaged(error.message) ||
      (error.cause instanceof Error &&
         DUCKDB_FATAL_ERROR.test(error.cause.message))
   );
}

/** Open `file` and make sure it holds the table; closed again when it cannot. */
async function openWithTable(file: string): Promise<DuckDBConnection> {
   const db = new DuckDBConnection(file, { disposable: true });
   try {
      await db.initialize();
      await db.run(DERIVED_TABLE);
      const columns = await db.all<Record<string, unknown>>(
         "SELECT column_name, data_type, is_nullable FROM duckdb_columns() WHERE table_name = 'derived' ORDER BY column_index",
      );
      const key = await db.get<{ constraint_column_names: string[] }>(
         "SELECT constraint_column_names FROM duckdb_constraints() WHERE table_name = 'derived' AND constraint_type = 'PRIMARY KEY'",
      );
      const shape = JSON.stringify({
         columns: columns.map((c) => [
            c.column_name,
            c.data_type,
            c.is_nullable,
         ]),
         primaryKey: key?.constraint_column_names ?? [],
      });
      if (shape !== DERIVED_SHAPE) {
         throw new Error("the derived table has another shape");
      }
      return db;
   } catch (error) {
      await db.close().catch(() => undefined);
      throw error;
   }
}

class DerivedFile implements DerivedPlace {
   private constructor(
      private readonly file: string,
      private db: DuckDBConnection,
   ) {}

   static async open(file: string): Promise<DerivedFile> {
      return new DerivedFile(file, await DerivedFile.openAt(file));
   }

   private static async openAt(file: string): Promise<DuckDBConnection> {
      if (file === ":memory:") return openWithTable(file);
      const name = path.basename(file);
      let first: unknown;
      try {
         const marked = fs.existsSync(damagedMarkOf(file));
         if (marked) await deleteDerivedFiles(file);
         const db = await openWithTable(file);
         if (marked) sayRemade(name, "found_damaged_before");
         return db;
      } catch (error) {
         first = error;
      }
      // Never deleted from under a process that has it open.
      if (!heldByAnotherProcess(messageOf(first))) {
         try {
            await deleteDerivedFiles(file);
            const db = await openWithTable(file);
            sayRemade(name, reasonOf(first));
            return db;
         } catch (error) {
            first = error;
         }
      }
      countDerivedFault("unavailable");
      logger.warn(
         `${name} could be neither opened nor made; the search indexes are kept in memory until the next start`,
         { code: "derived_store_unavailable", reason: reasonOf(first) },
      );
      return openWithTable(":memory:");
   }

   async use<T>(fn: (db: DuckDBConnection) => Promise<T>): Promise<T> {
      const db = this.db;
      try {
         return await fn(db);
      } catch (error) {
         if (this.db === db) {
            if (this.closed || !isDamage(error)) throw error;
            await (this.replacing ??= this.replace(db, error).finally(() => {
               this.replacing = null;
            }));
         }
         return fn(this.db);
      }
   }

   private closed = false;
   private replacing: Promise<void> | null = null;

   /**
    * Go on in memory. The damaged file stays where it is (nothing is deleted
    * under a running server) with a mark that has the next start delete it. A
    * mark that cannot be written costs only that: the next start meets the
    * damage again.
    */
   private async replace(
      damaged: DuckDBConnection,
      error: unknown,
   ): Promise<void> {
      const next = await openWithTable(":memory:");
      if (damaged.path !== ":memory:") {
         countDerivedFault("damaged");
         logger.warn(
            `${path.basename(this.file)} is damaged; the search indexes are kept in memory, and the next start makes the file again`,
            { code: "derived_store_damaged", reason: reasonOf(error) },
         );
         await fs.promises
            .writeFile(damagedMarkOf(this.file), "")
            .catch(() => undefined);
      }
      this.db = next;
      await damaged.close().catch(() => undefined);
   }

   async close(): Promise<void> {
      this.closed = true;
      await this.replacing?.catch(() => undefined);
      await this.db.close();
   }
}

function sayRemade(name: string, reason: string): void {
   countDerivedFault("remade");
   logger.warn(
      `${name} could not be used and was made again; the search indexes are built anew`,
      { code: "derived_store_remade", reason },
   );
}

function messageOf(error: unknown): string {
   return error instanceof Error ? error.message : String(error);
}

/** A code for the log, never DuckDB's text: it can quote a value or a path. */
function reasonOf(error: unknown): string {
   const message = messageOf(error);
   if (heldByAnotherProcess(message)) return "held_by_another_process";
   if (isDamage(error)) return "damaged";
   if (/another shape/.test(message)) return "another_shape";
   return errorCodeOf(error) ?? "not_opened";
}
