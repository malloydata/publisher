// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The statements the catalog's repositories and the migration runner issue,
 * with positional `?` parameters. A driver that numbers its parameters
 * (`$1`) translates them.
 */
export interface CatalogQueries {
   run(query: string, params?: unknown[]): Promise<void>;
   all<T>(query: string, params?: unknown[]): Promise<T[]>;
   get<T>(query: string, params?: unknown[]): Promise<T | null>;
}

/**
 * A transaction whose statement failed, with the failure swallowed, reached
 * its end: the database had already rolled it back, so nothing of it is in the
 * store. `cause` is the first statement's failure. Both databases answer the
 * COMMIT of such a transaction without an error (DuckDB from 2.0, Postgres
 * always), so each driver tells it apart itself.
 */
export class StoreTransactionAbortedError extends Error {
   constructor(cause: unknown) {
      super(
         "The store transaction was not committed: a statement in it had failed, so the database rolled it back",
         { cause },
      );
      this.name = "StoreTransactionAbortedError";
   }
}

/**
 * The catalog's database as the repositories and the migration runner reach
 * it (docs/publisher-v1.md, "Step 3"). Today its one implementation is the
 * embedded `publisher.db` (`DuckDBConnection`); anything particular to one
 * database, such as how it reports a duplicate key, stays behind this
 * interface, so a second backend implements it rather than the repositories.
 */
export interface CatalogDriver extends CatalogQueries {
   /** Which database this is, for the few reads whose SQL differs (the shape check). */
   readonly dialect: "duckdb" | "postgres";
   /**
    * Run `fn` as one transaction: every statement it issues through `tx`
    * commits together, or none does, and nothing else on this driver runs
    * between them. That holds within one process (the driver serializes its
    * statements); across processes on one Postgres catalog the guard is a
    * write's `expectedRevision` (#2510), and one process per catalog the
    * store's lock enforces.
    *
    * A statement that fails ends the transaction, even when `fn` catches the
    * error: the call then throws {@link StoreTransactionAbortedError}.
    */
   transaction<T>(fn: (tx: CatalogQueries) => Promise<T>): Promise<T>;
   /**
    * Whether `err` is this database refusing a duplicate unique or primary
    * key; with `column`, a duplicate on that key column only.
    */
   isUniqueViolation(err: unknown, column?: string): boolean;
}
