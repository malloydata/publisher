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
    */
   transaction<T>(fn: (tx: CatalogQueries) => Promise<T>): Promise<T>;
   /**
    * Whether `err` is this database refusing a duplicate unique or primary
    * key; with `column`, a duplicate on that key column only.
    */
   isUniqueViolation(err: unknown, column?: string): boolean;
}
