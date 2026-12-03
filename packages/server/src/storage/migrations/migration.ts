// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { createHash } from "crypto";
import type { TransactionQueries } from "../duckdb/DuckDBConnection";

/**
 * One recorded, forward-only change to `publisher.db` (docs/migrations.md).
 *
 * A migration is applied once, in `id` order, inside its own transaction,
 * and recorded in `schema_migrations` in that same transaction: a migration
 * that throws leaves neither its changes nor its ledger row behind. A
 * migration that has shipped in a release is never edited; a change to it is
 * a new migration.
 */
export interface Migration {
   /** Position in the ledger: 1, 2, 3, … with no gaps. */
   readonly id: number;
   /** `snake_case`, the file name after its number (`0001_baseline.ts`). */
   readonly name: string;
   /**
    * Whether the previous release can still open the store after this
    * migration: true for additions it ignores (a new table, a nullable
    * column, an index), false for anything it would misread. An older
    * release refuses a store that recorded a migration it does not know whose
    * flag is false, with `PUBLISHER_STORE_TOO_NEW`.
    */
   readonly compatibleWithPrior: boolean;
   /**
    * The SQL the migration applies. Without `run` they are executed in order;
    * with `run`, `run` executes them where they belong among its other steps.
    * They are what the ledger's checksum covers.
    */
   readonly statements: readonly string[];
   /**
    * For a migration whose steps depend on what the store holds (a guarded
    * drop, a data move): it runs inside the migration's transaction and must
    * issue every statement through `tx`. `applyStatements` executes
    * `statements` in order.
    */
   readonly run?: (
      tx: TransactionQueries,
      applyStatements: () => Promise<void>,
   ) => Promise<void>;
}

/**
 * SHA-256 over the migration's id, name and statements.
 *
 * Not over `run`'s source: the server ships as a Bun bundle, which renames
 * identifiers to keep modules apart, so the same `run` reads differently in
 * the source tree and in the bundle, and a store migrated by one would look
 * edited to the other. `migrations.spec.ts` pins every shipped migration's
 * checksum instead, which catches an edit to either half in CI.
 */
export function migrationChecksum(migration: Migration): string {
   const hash = createHash("sha256");
   hash.update(`${migration.id}\0${migration.name}\0`);
   for (const statement of migration.statements) {
      hash.update(normalizeStatement(statement));
      hash.update("\0");
   }
   return hash.digest("hex");
}

/** Whitespace-insensitive, so re-indenting a template literal is not an edit. */
function normalizeStatement(statement: string): string {
   return statement.replace(/\s+/g, " ").trim();
}

/** `0001_baseline`, as logs and refusals name a migration. */
export function migrationLabel(m: { id: number; name: string }): string {
   return `${String(m.id).padStart(4, "0")}_${m.name}`;
}
