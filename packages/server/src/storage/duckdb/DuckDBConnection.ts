// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   DuckDBConnection as NeoConnection,
   DuckDBInstance,
   type DuckDBValue,
} from "@duckdb/node-api";
import * as path from "path";
import { errorCodeOf } from "../../error_code";
import { Lock } from "../../service/locks";
import { StoreUnrecoverableError } from "../../errors";
import { logger } from "../../logger";
import { markStoreUnrecoverable } from "../../liveness";
import { DUCKDB_FATAL_ERROR, fatalErrorType } from "../../duckdb_fatal";
import {
   DUCKDB_STORAGE_COMPATIBILITY_VERSION,
   getDuckDBBulkDeallocationFlushThreshold,
   getDuckDBMemoryLimit,
   getDuckDBTempDirectory,
   getDuckDBThreads,
   withAsyncThreadsCap,
   withDisabledOptimizers,
} from "../../config";
import {
   StoreTransactionAbortedError,
   type CatalogDriver,
   type CatalogQueries,
} from "../catalog_driver";

/**
 * The `memory_limit` / `temp_directory` / `threads` (and with it
 * `async_threads`) instance options, when configured, each one unset leaving
 * DuckDB's default; the allocator's flush threshold, which the session funnel
 * sets on every other session and this store, opened outside it and held open
 * for the server's lifetime, takes here (see docs/performance.md); the
 * storage format a rollback can still read; and the optimizers every instance
 * runs without.
 */
function duckDBInstanceResourceOptions(): Record<string, string> {
   const options: Record<string, string> = {
      allocator_bulk_deallocation_flush_threshold:
         getDuckDBBulkDeallocationFlushThreshold(),
      storage_compatibility_version: DUCKDB_STORAGE_COMPATIBILITY_VERSION,
      disabled_optimizers: withDisabledOptimizers(),
   };
   const threads = getDuckDBThreads();
   if (threads !== undefined) {
      options["threads"] = threads;
   }
   withAsyncThreadsCap(options);
   const memoryLimit = getDuckDBMemoryLimit();
   if (memoryLimit !== undefined) {
      options["memory_limit"] = memoryLimit;
   }
   const tempDirectory = getDuckDBTempDirectory();
   if (tempDirectory !== undefined) {
      options["temp_directory"] = tempDirectory;
   }
   return options;
}

/**
 * Whether `err` is a UNIQUE / PRIMARY KEY violation. DuckDB reports one as a
 * plain Error whose message names the duplicate key ("Duplicate key ...
 * violates primary key constraint"), so this matches that text.
 */
export function isUniqueViolation(err: unknown): boolean {
   return (
      err instanceof Error &&
      /duplicate key|unique constraint|primary key constraint/i.test(
         err.message,
      )
   );
}

/**
 * The statements available inside {@link DuckDBConnection.transaction}. They
 * run on the transaction's connection without taking its mutex, which the
 * transaction already holds.
 */
export type TransactionQueries = CatalogQueries;

/**
 * Embedded persistence layer for the publisher's own metadata (environments,
 * packages, connections, materializations, build manifests) in `publisher.db`.
 *
 * This is a plain DAO over a durable, exclusively-owned DuckDB handle -- it is
 * deliberately NOT Malloy's `@malloydata/db-duckdb` connection, which is an
 * analytical query connection (no prepared-statement parameter binding, a
 * `:memory:` primary with ATTACH/DETACH/idle lifecycle, pooled/shared
 * instances, and a poison-pill close). Those semantics are wrong for a
 * source-of-truth store that must hold one handle open for the server's
 * lifetime and run parameterized CRUD.
 *
 * It wraps `@duckdb/node-api` (the same DuckDB engine Malloy pulls in), so the
 * repo carries a single DuckDB engine rather than a second, redundant driver.
 */
/**
 * The handle closed, but the file may not hold every commit: the log
 * (`.wal`) beside it still does, and the next open replays it. Shutdown
 * reports it as `store_close_failed` with this class as the cause.
 */
export class StoreCloseIncompleteError extends Error {
   constructor(reason: string, cause?: unknown) {
      super(`publisher.db closed without a checkpoint: ${reason}`, { cause });
      this.name = "StoreCloseIncompleteError";
   }
}

export class DuckDBConnection implements CatalogDriver {
   readonly dialect = "duckdb";
   private instance: DuckDBInstance | null = null;
   private connection: NeoConnection | null = null;
   private dbPath: string;
   /** The store's own connection (`storeConn`, rank 95): one call at a time. */
   private readonly mutex: Lock;
   /** The type of a fatal error the current instance hit, until it is replaced. */
   private invalidatedBy: "INTERNAL" | "FATAL" | null = null;
   /** A replacement failed to open; the next call retries once. */
   private reopenPending = false;
   /** The instance's native state is unknown, so no statement runs until a restart. */
   private unrecoverable = false;

   /**
    * A `disposable` database holds nothing that cannot be made again
    * (derived_file.ts). Its owner replaces it when it fails, so a fatal error
    * closes it for good, quietly, and never fails liveness.
    */
   private readonly disposable: boolean;

   constructor(dbPath?: string, options: { disposable?: boolean } = {}) {
      this.dbPath = dbPath || path.join(process.cwd(), "publisher.db");
      this.disposable = options.disposable ?? false;
      // Its key sorts after the records' own, so a delete may take it while it
      // holds the records' connection, and never the other way round.
      this.mutex = new Lock(
         "storeConn",
         this.disposable ? "duckdb-derived" : "duckdb",
      );
   }

   /** The file this connection opens (`:memory:` for an in-memory database). */
   get path(): string {
      return this.dbPath;
   }

   async initialize(): Promise<void> {
      try {
         await this.open();
      } catch (err) {
         const message = err instanceof Error ? err.message : String(err);
         if (!this.disposable) {
            logger.error("Failed to create DuckDB database:", err);
         }
         throw new Error(`Failed to initialize DuckDB: ${message}`);
      }
   }

   private async open(): Promise<void> {
      // This long-lived instance sizes its memory from the container like
      // every other DuckDB, and the embedding index runs real compute on it,
      // so it shares the same resource budget. Malloy's session funnel never
      // sees this class, so instance config is the only hook.
      const instance = await DuckDBInstance.create(
         this.dbPath,
         duckDBInstanceResourceOptions(),
      );
      let connection: NeoConnection | undefined;
      try {
         connection = await instance.connect();
         await connection.run("SELECT 42 as answer");
         this.instance = instance;
         this.connection = connection;
      } catch (err) {
         // A half-opened connection or instance would keep the file locked against the retry.
         try {
            try {
               connection?.closeSync();
            } finally {
               instance.closeSync();
            }
         } catch {
            // A failed close leaves native state unknown: reopening the file could open it twice.
            this.markStoreUnrecoverable();
         }
         throw err;
      }
   }

   /**
    * Close the handle once the statement in flight, if any, has finished:
    * closing under a running statement frees what it is still using, which
    * hangs or crashes the process. A statement queued behind the close is
    * refused as not initialized rather than run on a closed handle.
    */
   async close(): Promise<void> {
      return this.mutex.run(async () => {
         // Why the file may not hold every commit once the handle is gone: a
         // checkpoint that failed, or a handle no checkpoint could run on.
         // Reported after the native cleanup, which runs either way.
         let incomplete: StoreCloseIncompleteError | undefined;
         try {
            if (this.connection) {
               // The native close is synchronous and checkpoints the file,
               // blocking the thread, so a caller's timer could not bound it.
               // The checkpoint runs here as a statement, which waits off the
               // thread; the native close then has nothing left to apply. A
               // handle a fatal error left runs no statement, and a checkpoint
               // that fails leaves the work to the native close, as before.
               if (this.dbPath !== ":memory:") {
                  if (this.invalidatedBy === null && !this.unrecoverable) {
                     await this.connection
                        .run("CHECKPOINT")
                        .catch((error: unknown) => {
                           incomplete = new StoreCloseIncompleteError(
                              "the checkpoint failed",
                              error,
                           );
                        });
                  } else {
                     incomplete = new StoreCloseIncompleteError(
                        "a fatal error left a handle no checkpoint can run on",
                     );
                  }
               }
               this.connection.closeSync();
               this.connection = null;
            } else if (
               this.dbPath !== ":memory:" &&
               (this.reopenPending || this.unrecoverable)
            ) {
               // Retired after a fatal error and never reopened: whatever the
               // log holds was never checkpointed into the file.
               incomplete = new StoreCloseIncompleteError(
                  "a fatal error retired the store and it was never reopened",
               );
            }
            if (this.instance) {
               this.instance.closeSync();
               this.instance = null;
            }
            this.reopenPending = false;
            // Not for an in-memory database: the migration runner builds and
            // closes a scratch one on every boot to check the store's schema,
            // and a "closed" line there reads as the real store going away.
            if (this.dbPath !== ":memory:") {
               logger.debug("DuckDB connection closed", { path: this.dbPath });
            }
         } catch (err) {
            const message = err instanceof Error ? err.message : String(err);
            throw new Error(`Failed to close DuckDB connection: ${message}`);
         }
         if (incomplete) throw incomplete;
      });
   }

   async isInitialized(): Promise<boolean> {
      if (!this.connection) return false;

      return this.mutex.run(async () => {
         if (!this.connection) return false;
         try {
            const reader = await this.connection.runAndReadAll(
               "SELECT name FROM sqlite_master WHERE type='table' AND name='environments'",
            );
            return reader.getRowObjectsJS().length > 0;
         } catch {
            return false;
         }
      });
   }

   async run(query: string, params?: unknown[]): Promise<void> {
      return this.mutex.run(async () => {
         const connection = await this.liveConnection();
         try {
            await this.runUnlocked(connection, query, params);
         } finally {
            await this.replaceIfInvalidated();
         }
      });
   }

   async all<T>(query: string, params?: unknown[]): Promise<T[]> {
      return this.mutex.run(async () => {
         const connection = await this.liveConnection();
         try {
            return await this.allUnlocked<T>(connection, query, params);
         } finally {
            await this.replaceIfInvalidated();
         }
      });
   }

   isUniqueViolation(err: unknown, column?: string): boolean {
      // DuckDB names the key's value, not the index: `Duplicate key "col: v"`.
      return (
         isUniqueViolation(err) &&
         (column === undefined ||
            (err as Error).message.includes(`Duplicate key "${column}:`))
      );
   }

   async get<T>(query: string, params?: unknown[]): Promise<T | null> {
      const rows = await this.all<T>(query, params);
      return rows.length > 0 ? rows[0] : null;
   }

   /**
    * Run `fn` as one transaction: every statement it issues through `tx`
    * commits together, or none does. The connection's mutex is held from
    * BEGIN to COMMIT/ROLLBACK, so no other statement on this connection can
    * interleave: a read inside `fn` and the write that depends on it see the
    * same state, which a sequence of `run`/`all` calls (each taking the mutex
    * on its own) cannot promise.
    *
    * `fn` must issue its statements through `tx`. Calling this connection's own
    * `run`/`all`/`get` from inside it waits for the mutex `fn` holds, forever.
    * A throw from `fn` rolls back and is rethrown unchanged. A failed statement
    * whose error `fn` catches still ends the transaction, and this throws
    * {@link StoreTransactionAbortedError}.
    */
   async transaction<T>(
      fn: (tx: TransactionQueries) => Promise<T>,
   ): Promise<T> {
      return this.mutex.run(async () => {
         const connection = await this.liveConnection();
         let firstFailure: unknown;
         const all = async <R>(query: string, params?: unknown[]) => {
            try {
               return await this.allUnlocked<R>(connection, query, params);
            } catch (err) {
               firstFailure ??= err;
               throw err;
            }
         };
         const tx: TransactionQueries = {
            run: async (query, params) => {
               try {
                  await this.runUnlocked(connection, query, params);
               } catch (err) {
                  firstFailure ??= err;
                  throw err;
               }
            },
            all,
            get: async <R>(query: string, params?: unknown[]) => {
               const rows = await all<R>(query, params);
               return rows.length > 0 ? rows[0] : null;
            },
         };
         try {
            await this.runUnlocked(connection, "BEGIN TRANSACTION");
            try {
               const result = await fn(tx);
               // DuckDB answers the COMMIT of an aborted transaction as a
               // success and rolls it back; any other statement in it fails.
               try {
                  await this.runUnlocked(connection, "SELECT 1");
               } catch (err) {
                  throw firstFailure === undefined
                     ? err
                     : new StoreTransactionAbortedError(firstFailure);
               }
               await this.runUnlocked(connection, "COMMIT");
               return result;
            } catch (err) {
               // Also after a failed COMMIT, so the connection is never left
               // inside an open transaction. DuckDB has usually rolled that one
               // back already, and the ROLLBACK then fails harmlessly.
               try {
                  await this.runUnlocked(connection, "ROLLBACK");
               } catch (rollbackErr) {
                  logger.debug("DuckDB ROLLBACK after a failed transaction", {
                     error: rollbackErr,
                  });
               }
               throw err;
            }
         } finally {
            await this.replaceIfInvalidated();
         }
      });
   }

   private markStoreUnrecoverable(): void {
      this.unrecoverable = true;
      if (!this.disposable) markStoreUnrecoverable();
   }

   /** The open connection; call under the mutex, so a queued call sees a replacement. */
   private async liveConnection(): Promise<NeoConnection> {
      if (this.unrecoverable) throw new StoreUnrecoverableError();
      if (!this.connection && this.reopenPending) {
         this.reopenPending = false;
         try {
            await this.open();
         } catch {
            // Two failed opens in a row: restarting the pod is the recovery.
            this.markStoreUnrecoverable();
            throw new StoreUnrecoverableError();
         }
      }
      if (!this.connection) {
         throw new Error("Database not initialized");
      }
      return this.connection;
   }

   /** After a fatal error, drop the dead instance and open a fresh one; call under the mutex. */
   private async replaceIfInvalidated(): Promise<void> {
      const type = this.invalidatedBy;
      if (!type) return;
      this.invalidatedBy = null;
      if (this.disposable) {
         this.unrecoverable = true;
         try {
            this.connection?.closeSync();
            this.instance?.closeSync();
         } catch {
            // Its native state is unknown; no statement reaches it again.
         }
         this.connection = null;
         this.instance = null;
         return;
      }
      logger.error("The publisher.db DuckDB instance was invalidated", {
         code: "duckdb_store_invalidated",
         fatalType: type,
      });
      // Closing a dead file instance does not checkpoint, so only committed data survives.
      try {
         this.connection?.closeSync();
         this.instance?.closeSync();
      } catch {
         // A failed close leaves native state unknown: reopening the file could open it twice, so only a restart recovers.
         this.markStoreUnrecoverable();
         return;
      }
      this.connection = null;
      this.instance = null;
      try {
         await this.open();
      } catch (err) {
         // A cleanup that failed inside open() already marked the store unrecoverable, which liveConnection() checks before this.
         this.reopenPending = true;
         logger.error("The publisher.db DuckDB instance did not reopen", {
            code: "duckdb_store_reopen_failed",
            errorCode: errorCodeOf(err),
         });
      }
   }

   /** The error a failed statement throws; a fatal native error also marks the instance for replacement. */
   private statementFailure(err: unknown, query: string): Error {
      const message = err instanceof Error ? err.message : String(err);
      const fatal =
         err instanceof Error && DUCKDB_FATAL_ERROR.test(err.message)
            ? err
            : undefined;
      // `??=`: a transaction's ROLLBACK after the failing statement raises its own FATAL.
      if (fatal) this.invalidatedBy ??= fatalErrorType(fatal);
      return new Error(
         `Query execution failed: ${message}\nQuery: ${query}`,
         fatal ? { cause: fatal } : undefined,
      );
   }

   private async runUnlocked(
      connection: NeoConnection,
      query: string,
      params?: unknown[],
   ): Promise<void> {
      try {
         await connection.run(query, params as DuckDBValue[]);
      } catch (err) {
         throw this.statementFailure(err, query);
      }
   }

   private async allUnlocked<T>(
      connection: NeoConnection,
      query: string,
      params?: unknown[],
   ): Promise<T[]> {
      try {
         const reader = await connection.runAndReadAll(
            query,
            params as DuckDBValue[],
         );
         return reader.getRowObjectsJS() as T[];
      } catch (err) {
         throw this.statementFailure(err, query);
      }
   }
}
