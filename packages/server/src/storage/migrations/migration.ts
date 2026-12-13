// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { CatalogQueries } from "../catalog_driver";
import { MIGRATION_CHECKSUMS, MIGRATION_PREVIOUS_CHECKSUMS } from "./checksums";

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
    * Whether it only reshapes what a release left in `publisher.db`. A
    * Postgres catalog, which no release before store.postgresUrl wrote, records it
    * without running it: its guards read table names a schema shared with
    * another application can hold too.
    */
   readonly embeddedOnly?: boolean;
   /**
    * The SQL the migration applies. Without `run` they are executed in order;
    * with `run`, `run` executes them where they belong among its other steps.
    * The ledger's checksum covers the whole file, not only these.
    */
   readonly statements: readonly string[];
   /**
    * For a migration whose steps depend on what the store holds (a guarded
    * drop, a data move): it runs inside the migration's transaction and must
    * issue every statement through `tx`. `applyStatements` executes
    * `statements` in order.
    */
   readonly run?: (
      tx: CatalogQueries,
      applyStatements: () => Promise<void>,
   ) => Promise<void>;
}

/**
 * The checksum the ledger records for `migration`: the SHA-256 of its file,
 * `run` step included, and of the guards it imports (file_checksums.ts), from
 * the committed checksums.ts. Read from that list rather than from the
 * migration object because the server ships as a Bun bundle, which rewrites a
 * `run` step's source; the list carries the file's own hash into the bundle.
 * Throws for a migration the list does not hold:
 * `bun run generate-migration-checksums` writes it.
 */
export function migrationChecksum(migration: Migration): string {
   const label = migrationLabel(migration);
   const checksum = MIGRATION_CHECKSUMS[label];
   if (checksum === undefined) {
      throw new Error(
         `Migration ${label} has no checksum in checksums.ts: run \`bun run generate-migration-checksums\``,
      );
   }
   return checksum;
}

/**
 * Checksums of earlier copies of `migration` that a store may have recorded
 * and still opens with: a shipped migration rewritten on purpose
 * (`--accept-previous`). Empty for almost every migration.
 */
export function migrationPreviousChecksums(
   migration: Migration,
): readonly string[] {
   return MIGRATION_PREVIOUS_CHECKSUMS[migrationLabel(migration)] ?? [];
}

/** `0001_drop_projects_schema`, as logs and refusals name a migration. */
export function migrationLabel(m: { id: number; name: string }): string {
   return `${String(m.id).padStart(4, "0")}_${m.name}`;
}
