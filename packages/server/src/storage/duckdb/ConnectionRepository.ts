// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { logger } from "../../logger";
import { redactSecrets } from "../../redaction";
import { ConnectionRecord } from "../DatabaseInterface";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type { RevisionedWrite } from "../revision";
import {
   deleteEnvironmentSecrets,
   deleteSecret,
   readEntries,
   refuseLostSecrets,
   writeSettings,
} from "../secrets";
import { sealConfig } from "../secret_cipher";
import { newId, Row, rowRevision, rowTimestamps, updateRow } from "./rows";

/** An error's message, or the thrown value as text, masked as a log line's is. */
function messageOf(err: unknown): string {
   return redactSecrets(
      err instanceof Error ? err.message : String(err),
      "operator",
   );
}

export class ConnectionRepository {
   constructor(private db: CatalogDriver) {}

   async listConnections(environmentId: string): Promise<ConnectionRecord[]> {
      try {
         return await this.read(
            "SELECT * FROM connections WHERE environment_id = ? ORDER BY name",
            [environmentId],
         );
      } catch (err: unknown) {
         // As a field: winston (no splat format) drops a positional detail.
         logger.error("Failed to get connections:", {
            environmentId,
            error: messageOf(err),
         });
         throw err;
      }
   }

   async getConnectionById(id: string): Promise<ConnectionRecord | null> {
      const [found] = await this.read(
         "SELECT * FROM connections WHERE id = ?",
         [id],
      );
      return found ?? null;
   }

   async getConnectionByName(
      environmentId: string,
      name: string,
   ): Promise<ConnectionRecord | null> {
      const [found] = await this.read(
         "SELECT * FROM connections WHERE environment_id = ? AND name = ?",
         [environmentId, name],
      );
      return found ?? null;
   }

   /** The rows and their secrets in one transaction, so a write between the two is never half read. */
   private read(sql: string, params: unknown[]): Promise<ConnectionRecord[]> {
      return this.db.transaction((tx) => connectionsOf(tx, sql, params));
   }

   async createConnection(
      connection: Omit<
         ConnectionRecord,
         "id" | "createdAt" | "updatedAt" | "revision"
      >,
   ): Promise<ConnectionRecord> {
      const id = newId();
      const now = new Date();

      try {
         // The row, its settings and its secret in one transaction.
         await this.db.transaction(async (tx) => {
            await tx.run(
               `INSERT INTO connections (id, environment_id, name, type, config, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)`,
               [
                  id,
                  connection.environmentId,
                  connection.name,
                  connection.type,
                  JSON.stringify(
                     sealConfig(connection.config, {
                        table: "connections",
                        rowId: id,
                     }),
                  ),
                  now.toISOString(),
                  now.toISOString(),
               ],
            );
            await writeSettings(
               tx,
               "connections",
               id,
               connection.config,
               now.toISOString(),
            );
         });

         return {
            id,
            ...connection,
            createdAt: now,
            revision: 1,
            updatedAt: now,
         };
      } catch (err: unknown) {
         logger.error("Failed to create connection:", {
            environmentId: connection.environmentId,
            connectionName: connection.name,
            error: messageOf(err),
         });
         throw err;
      }
   }

   async updateConnection(
      id: string,
      updates: Partial<ConnectionRecord>,
      options: RevisionedWrite = {},
   ): Promise<ConnectionRecord> {
      const existing = await this.getConnectionById(id);
      if (!existing) {
         throw new Error(`Connection with id ${id} not found`);
      }
      if (updates.config !== undefined) {
         refuseLostSecrets(existing.name, existing.config, updates.config);
      }

      await this.db.transaction(async (tx) => {
         await updateRow(
            tx,
            "connections",
            id,
            {
               name: updates.name,
               type: updates.type,
               config:
                  updates.config !== undefined
                     ? JSON.stringify(
                          sealConfig(updates.config, {
                             table: "connections",
                             rowId: id,
                          }),
                       )
                     : undefined,
            },
            [],
            options,
         );
         if (updates.config !== undefined) {
            await writeSettings(
               tx,
               "connections",
               id,
               updates.config,
               new Date().toISOString(),
            );
         }
      });

      return this.getConnectionById(id) as Promise<ConnectionRecord>;
   }

   async deleteConnection(id: string): Promise<void> {
      await this.db.transaction(async (tx) => {
         await deleteConnectionRow(tx, id);
      });
   }

   /** One transaction, so a prune that fails part-way removes none of its rows. */
   async deleteConnections(ids: string[]): Promise<void> {
      if (ids.length === 0) return;
      await this.db.transaction(async (tx) => {
         for (const id of ids) {
            await deleteConnectionRow(tx, id);
         }
      });
   }

   async deleteConnectionsByEnvironmentId(id: string): Promise<void> {
      await this.db.transaction(async (tx) => {
         await deleteEnvironmentSecrets(tx, "connections", id);
         await tx.run("DELETE FROM connections WHERE environment_id = ?", [id]);
      });
   }
}

/** Delete connection `id`, with its secret and what checks found through it. */
async function deleteConnectionRow(
   tx: CatalogQueries,
   id: string,
): Promise<void> {
   await deleteSecret(tx, "connections", id);
   await tx.run(
      `DELETE FROM input_observations WHERE EXISTS (
          SELECT 1 FROM connections c
           WHERE c.id = ? AND c.environment_id = input_observations.environment_id
             AND c.name = input_observations.connection_name)`,
      [id],
   );
   await tx.run("DELETE FROM connections WHERE id = ?", [id]);
}

/** The connections `sql` selects, each entry read from its settings and secret. */
async function connectionsOf(
   q: CatalogQueries,
   sql: string,
   params: unknown[],
): Promise<ConnectionRecord[]> {
   const rows = await q.all<Row>(sql, params);
   const entries = await readEntries(
      q,
      "connections",
      rows.map((row) => ({
         id: row.id as string,
         settings: row.settings,
         secret_ref: row.secret_ref,
      })),
   );
   return rows.map((row) => ({
      id: row.id as string,
      environmentId: row.environment_id as string,
      name: row.name as string,
      type: row.type as ConnectionRecord["type"],
      // The entry with its name and type, the row's own columns, as it was
      // written (a partial update merges over it); `resource` and
      // `withheldFields`, which only the API answers with, are not kept.
      config: {
         name: row.name as string,
         type: row.type as string,
         ...entries.get(row.id as string)!,
      },
      ...rowTimestamps(row),
      ...rowRevision(row),
   }));
}
