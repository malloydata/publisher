// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { logger } from "../../logger";
import { redactSecrets } from "../../redaction";
import { ConnectionRecord } from "../DatabaseInterface";
import type { CatalogDriver } from "../catalog_driver";
import type { RevisionedWrite } from "../revision";
import {
   deleteEnvironmentSecrets,
   deleteSecret,
   writeSettings,
} from "../secrets";
import { openConfigLeniently, sealConfig } from "../secret_cipher";
import {
   newId,
   Row,
   rowRevision,
   rowTimestamps,
   storedJson,
   updateRow,
} from "./rows";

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
         const rows = await this.db.all<Row>(
            "SELECT * FROM connections WHERE environment_id = ? ORDER BY name",
            [environmentId],
         );
         return rows.map(mapToConnection);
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
      const row = await this.db.get<Row>(
         "SELECT * FROM connections WHERE id = ?",
         [id],
      );
      return row ? mapToConnection(row) : null;
   }

   async getConnectionByName(
      environmentId: string,
      name: string,
   ): Promise<ConnectionRecord | null> {
      const row = await this.db.get<Row>(
         "SELECT * FROM connections WHERE environment_id = ? AND name = ?",
         [environmentId, name],
      );
      return row ? mapToConnection(row) : null;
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
         await deleteSecret(tx, "connections", id);
         await tx.run("DELETE FROM connections WHERE id = ?", [id]);
      });
   }

   /** One transaction, so a prune that fails part-way removes none of its rows. */
   async deleteConnections(ids: string[]): Promise<void> {
      if (ids.length === 0) return;
      await this.db.transaction(async (tx) => {
         for (const id of ids) {
            await deleteSecret(tx, "connections", id);
            await tx.run("DELETE FROM connections WHERE id = ?", [id]);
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

function mapToConnection(row: Row): ConnectionRecord {
   return {
      id: row.id as string,
      environmentId: row.environment_id as string,
      name: row.name as string,
      type: row.type as ConnectionRecord["type"],
      // Leniently: a value no key opens stays its envelope, so only this
      // connection fails, when it is used (unreadableSecretField), and the
      // rest of its environment still lists and loads.
      config: openConfigLeniently(
         storedJson(row.config),
         { table: "connections", rowId: row.id as string },
         `connection ${row.name as string}`,
      ).config,
      ...rowTimestamps(row),
      ...rowRevision(row),
   };
}
