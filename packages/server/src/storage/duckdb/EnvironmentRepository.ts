// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { logger } from "../../logger";
import { EnvironmentRecord } from "../DatabaseInterface";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type { RevisionedWrite } from "../revision";
import { deleteEnvironmentSecrets } from "../secrets";
import { newId, Row, rowRevision, rowTimestamps, updateRow } from "./rows";
import { VERSION_TABLES } from "./VersionRepository";

export class EnvironmentRepository {
   constructor(private db: CatalogDriver) {}

   async listEnvironments(): Promise<EnvironmentRecord[]> {
      const rows = await this.db.all<Row>(
         "SELECT * FROM environments ORDER BY name",
      );
      return rows.map(mapToEnvironment);
   }

   async getEnvironmentById(id: string): Promise<EnvironmentRecord | null> {
      const row = await this.db.get<Row>(
         "SELECT * FROM environments WHERE id = ?",
         [id],
      );
      return row ? mapToEnvironment(row) : null;
   }

   async getEnvironmentByName(name: string): Promise<EnvironmentRecord | null> {
      const row = await this.db.get<Row>(
         "SELECT * FROM environments WHERE name = ?",
         [name],
      );
      return row ? mapToEnvironment(row) : null;
   }

   async createEnvironment(
      environment: Omit<
         EnvironmentRecord,
         "id" | "createdAt" | "updatedAt" | "revision"
      > & { id?: string },
   ): Promise<EnvironmentRecord> {
      const id = environment.id ?? newId();
      const now = new Date();

      try {
         await this.db.run(
            `INSERT INTO environments (id, name, path, description, metadata, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)`,
            [
               id,
               environment.name,
               environment.path,
               environment.description || null,
               // No wire-shaped JSON in the row (docs/publisher-v1.md, step 3).
               null,
               now.toISOString(),
               now.toISOString(),
            ],
         );

         return {
            id,
            ...environment,
            createdAt: now,
            revision: 1,
            updatedAt: now,
         };
      } catch (err: unknown) {
         // A duplicate name: another create got there first.
         if (this.db.isUniqueViolation(err)) {
            const existing = await this.getEnvironmentByName(environment.name);
            if (existing) {
               logger.info("Returning existing environment");
               return existing;
            }
         }
         throw err;
      }
   }

   async updateEnvironment(
      id: string,
      updates: Partial<EnvironmentRecord>,
      options: RevisionedWrite = {},
   ): Promise<EnvironmentRecord> {
      const existing = await this.getEnvironmentById(id);
      if (!existing) {
         throw new Error(`Environment with id ${id} not found`);
      }

      await updateRow(
         this.db,
         "environments",
         id,
         {
            name: updates.name !== existing.name ? updates.name : undefined,
            path: updates.path !== existing.path ? updates.path : undefined,
            description: updates.description,
         },
         [],
         options,
      );

      return this.getEnvironmentById(id) as Promise<EnvironmentRecord>;
   }

   async deleteEnvironment(id: string): Promise<void> {
      await this.db.run("DELETE FROM environments WHERE id = ?", [id]);
   }

   /**
    * Delete an environment with everything keyed by it: its ledger, runs,
    * connections, storage destinations, versions and packages go in one
    * transaction, then its own row. A version of one of its packages
    * publishes without any lock an environment delete takes, so its commit
    * lands wholly before that transaction (and goes with the environment) or
    * wholly after it (and is refused: its package has no row), never between
    * its versions and its packages. The environment's row is deleted after
    * the transaction commits (and is the one delete outside it, listed in
    * storage_transactions.spec.ts), because DuckDB refuses to delete a row in the
    * transaction that deleted the rows referencing it (its foreign-key
    * limitation); a crash between the two leaves an empty environment, which
    * deleting it again removes.
    */
   async deleteEnvironmentCascade(
      id: string,
      within?: (tx: CatalogQueries) => Promise<void>,
   ): Promise<void> {
      await this.db.transaction(async (tx) => {
         // The secrets its connections, destinations, syncs and credentials own go with them.
         await deleteEnvironmentSecrets(tx, "connections", id);
         await deleteEnvironmentSecrets(tx, "syncs", id);
         await deleteEnvironmentSecrets(tx, "credentials", id);
         await deleteEnvironmentSecrets(tx, "storage_destinations", id);
         for (const table of [
            ...VERSION_TABLES,
            "input_observations",
            "materialization_targets",
            "stored_generation_marks",
            "schema_claims",
            "materializations",
            "connections",
            "syncs",
            "credentials",
            "storage_destinations",
            "versions",
            "packages",
            "failed_first_publishes",
         ]) {
            await tx.run(`DELETE FROM ${table} WHERE environment_id = ?`, [id]);
         }
         // In the same commit: what the caller keyed by this environment
         // (retrieval's rows) goes with its children, or stays with them.
         await within?.(tx);
      });
      await this.deleteEnvironment(id);
   }
}

function mapToEnvironment(row: Row): EnvironmentRecord {
   return {
      id: row.id as string,
      name: row.name as string,
      path: row.path as string,
      description: row.description as string | undefined,
      ...rowTimestamps(row),
      ...rowRevision(row),
   };
}
