// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type {
   CatalogHash,
   DestinationPlaceOf,
   OwnedSchema,
   SchemaClaim,
   SchemaClaimHolder,
   SchemaKey,
   SchemaOwner,
} from "../DatabaseInterface";
import type { CatalogDriver } from "../catalog_driver";
import { storedDestinationPlaces } from "./StorageDestinationRepository";

/**
 * The `schema_claims` table (migration `schema_claims`): the one package, of
 * any environment, whose pipelines own a schema of a lake catalog. A row goes
 * with its environment, or with the schema an operator drops; a package that
 * stops declaring the schema leaves its row, for a claim that names it as
 * `released`.
 */
export class SchemaClaimRepository {
   constructor(
      private readonly db: CatalogDriver,
      private readonly placeOf: DestinationPlaceOf,
   ) {}

   /** See ResourceRepository.getSchemaOwner. */
   async owner(key: SchemaKey): Promise<SchemaOwner | null> {
      const row = await this.db.get<{
         environment_id: string;
         name: string;
         package_name: string;
      }>(
         `SELECT c.environment_id, e.name, c.package_name FROM schema_claims c
            JOIN environments e ON e.id = c.environment_id
           WHERE c.catalog = ? AND c.schema_name = ?`,
         keyParams(key),
      );
      return (
         row && {
            environmentId: row.environment_id,
            environmentName: row.name,
            packageName: row.package_name,
         }
      );
   }

   /** See ResourceRepository.listOwnedSchemas. */
   async ownedIn(environmentId: string): Promise<OwnedSchema[]> {
      const rows = await this.db.all<{
         catalog: CatalogHash;
         schema_name: string;
         package_name: string;
      }>(
         `SELECT catalog, schema_name, package_name FROM schema_claims
           WHERE environment_id = ? ORDER BY catalog, schema_name`,
         [environmentId],
      );
      return rows.map((row) => ({
         catalog: row.catalog,
         schemaName: row.schema_name,
         packageName: row.package_name,
      }));
   }

   /** See ResourceRepository.isDestinationSchema. */
   async isDestination(key: SchemaKey): Promise<boolean> {
      return (await storedDestinationPlaces(this.db, this.placeOf)).some(
         isAt(keyParams(key)),
      );
   }

   /** See ResourceRepository.releaseSchema. */
   async release(key: SchemaKey, holder: SchemaClaimHolder): Promise<void> {
      await this.db.run(
         `DELETE FROM schema_claims
           WHERE catalog = ? AND schema_name = ? AND environment_id = ? AND package_name = ?`,
         [...keyParams(key), holder.environmentId, holder.packageName],
      );
   }

   /**
    * See ResourceRepository.claimSchema. The last statement compares the owner and
    * writes it, so two claims of one schema at once are ordered by the row's
    * key: the second compares with the owner the first wrote.
    *
    * Another environment's row is only ever deleted, never rewritten: a claim
    * read by the delete had its environment committed before it, so finding none
    * means it is gone, and two claimers that both free a row still meet on the
    * insert's key.
    *
    * A first claim reads the stored destinations in the transaction it writes in,
    * as a request's destinations read the claims (environment_change.ts): of two
    * at once, the later one sees the other and is refused.
    */
   async claim(claim: SchemaClaim): Promise<SchemaClaimHolder | null> {
      const key = keyParams(claim);
      const { environmentId, packageName } = claim;
      const decided = `CASE WHEN schema_claims.environment_id = ? AND schema_claims.package_name = ?
                            THEN ? ELSE schema_claims.package_name END`;
      const decidedParams = [
         environmentId,
         claim.released ?? null,
         packageName,
      ];
      const row = await this.db.transaction(async (tx) => {
         await tx.run(
            `DELETE FROM schema_claims
              WHERE catalog = ? AND schema_name = ? AND environment_id <> ?
                AND NOT EXISTS (
                   SELECT 1 FROM environments e
                    WHERE e.id = schema_claims.environment_id)`,
            [...key, environmentId],
         );
         if (
            claim.takeUnowned &&
            !(await tx.get(
               "SELECT 1 FROM schema_claims WHERE catalog = ? AND schema_name = ?",
               key,
            )) &&
            (await storedDestinationPlaces(tx, this.placeOf)).some(isAt(key))
         ) {
            return null;
         }
         return tx.get<{
            environment_id: string;
            package_name: string;
         }>(
            claim.takeUnowned
               ? `INSERT INTO schema_claims (catalog, schema_name, environment_id, package_name)
                  VALUES (?, ?, ?, ?)
                  ON CONFLICT (catalog, schema_name)
                  DO UPDATE SET package_name = ${decided}
                  RETURNING environment_id, package_name`
               : `UPDATE schema_claims SET package_name = ${decided}
                   WHERE catalog = ? AND schema_name = ?
                   RETURNING environment_id, package_name`,
            claim.takeUnowned
               ? [...key, environmentId, packageName, ...decidedParams]
               : [...decidedParams, ...key],
         );
      });
      return (
         row && {
            environmentId: row.environment_id,
            packageName: row.package_name,
         }
      );
   }
}

/** Whether a destination builds into the schema of `key`, {@link keyParams}'s. */
const isAt =
   ([catalog, schema]: readonly [string, string]) =>
   (place: SchemaKey) =>
      place.catalog === catalog && place.schemaName === schema;

/** The key's values as the table holds them: the schema in lower case, since DuckLake finds one whatever its case. */
function keyParams(key: SchemaKey): [string, string] {
   return [key.catalog, key.schemaName.toLowerCase()];
}
