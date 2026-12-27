// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { assertEnvironmentWritable } from "../service/logs/builtin_environment";
import { components } from "../api";
import { ConnectionNotFoundError } from "../errors";
import { logger } from "../logger";
import { buildEnvironmentMalloyConfig } from "../service/connections/connection";
import { mergeConnectionUpdate } from "../service/connections/connection_public_view";
import { refuseListedDestinationSchema } from "../service/connections/destination_overlap";
import { connectionDialectOf } from "../service/connections/types";
import type {
   ConnectionRecord,
   ResourceRepository,
} from "../storage/DatabaseInterface";
import type { ConnectionAdmin } from "../service/server_root/environment_ports";
import { parseEnvironmentName } from "../service/core/identity";
import { refuseNestedSyncs } from "../service/syncs/sync_service";

type ApiConnection = components["schemas"]["Connection"];
type ReleaseCallback = () => Promise<void>;
type ConnectionUpdateEnvironment = {
   runConnectionUpdateExclusive?: <T>(fn: () => Promise<T>) => Promise<T>;
   updateConnections?: (
      nextMalloyConfig: ReturnType<typeof buildEnvironmentMalloyConfig>,
      apiConnections?: ApiConnection[],
      afterPreviousRelease?: ReleaseCallback,
   ) => void;
   deleteConnection?: (connectionName: string) => Promise<void>;
   retireDuckDBConnectionFile?: (
      connectionName: string,
   ) => Promise<ReleaseCallback>;
};

async function runEnvironmentConnectionUpdate<T>(
   environment: ConnectionUpdateEnvironment,
   fn: () => Promise<T>,
): Promise<T> {
   if (environment.runConnectionUpdateExclusive) {
      return environment.runConnectionUpdateExclusive(fn);
   }
   return fn();
}

function updateEnvironmentConnections(
   environment: ConnectionUpdateEnvironment,
   nextMalloyConfig: ReturnType<typeof buildEnvironmentMalloyConfig>,
   afterPreviousRelease?: ReleaseCallback,
): void {
   environment.updateConnections?.(
      nextMalloyConfig,
      nextMalloyConfig.apiConnections,
      afterPreviousRelease,
   );
}

/**
 * Retire a deleted connection's local file now, under the connection lock, by
 * the type's own method when the environment has it; returns what removes the
 * retired file once the previous generation's connections are released.
 */
async function retireDeletedConnectionFile(
   environment: ConnectionUpdateEnvironment,
   deletedConnection: ApiConnection,
   connectionName: string,
): Promise<ReleaseCallback | undefined> {
   const retire = connectionDialectOf(deletedConnection.type)?.fileCleanup;
   if (retire !== undefined && typeof environment[retire] === "function") {
      return environment[retire]!(connectionName);
   }

   return undefined;
}

export class ConnectionService {
   private environmentStore: ConnectionAdmin;

   constructor(environmentStore: ConnectionAdmin) {
      this.environmentStore = environmentStore;
   }

   /**
    * The loaded environment and its catalog row's id, from memory: a write of
    * one connection reads no other resource's row. An environment not yet
    * bound to its row (none that is served) is looked up by name.
    */
   private async environmentRow(environmentName: string) {
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const repository = this.environmentStore.storageManager.getRepository();
      let environmentId = environment.catalogId?.() ?? null;
      if (!environmentId) {
         const row = await repository.getEnvironmentByName(environmentName);
         if (!row) {
            throw new Error(
               `Environment "${environmentName}" not found in database`,
            );
         }
         environmentId = row.id;
      }
      return { environment, environmentId, repository };
   }

   /** The connection's own row, or ConnectionNotFoundError. */
   private async connectionRow(
      repository: ResourceRepository,
      environmentId: string,
      environmentName: string,
      connectionName: string,
   ) {
      const row = await repository.getConnectionByName(
         environmentId,
         connectionName,
      );
      if (!row) {
         throw new ConnectionNotFoundError(
            `Connection "${connectionName}" not found in environment "${environmentName}"`,
         );
      }
      return row;
   }

   public async addConnection(
      environmentName: string,
      connectionName: string,
      payload: ApiConnection,
   ): Promise<void> {
      // Stored under the name the caller addressed (the controller refuses a
      // body naming another).
      await this.environmentStore.finishedInitialization;

      await assertEnvironmentWritable(
         this.environmentStore,
         environmentName,
         "adding a connection",
      );

      refuseNestedSyncs("Connection", [payload]);
      const connection: ApiConnection = { ...payload, name: connectionName };

      logger.info(
         `Adding connection "${connectionName}" to environment "${environmentName}"`,
      );

      const { environment, environmentId, repository } =
         await this.environmentRow(environmentName);
      const duplicate = new Error(
         `Connection "${connectionName}" already exists in environment "${environmentName}".`,
      );
      await runEnvironmentConnectionUpdate(environment, async () => {
         const existingConnections = environment.listApiConnections();
         // Checked under the lock, against what the environment holds; the
         // row's unique key backs it up.
         if (existingConnections.some((c) => c.name === connectionName)) {
            throw duplicate;
         }
         const nextMalloyConfig = buildEnvironmentMalloyConfig(
            [...existingConnections, connection],
            environment.metadata.location || "",
            false,
            {
               destinations: environment.listStorageDestinations(),
               environmentName: parseEnvironmentName(environmentName),
            },
         );
         await releasedOnFailure(nextMalloyConfig, async () => {
            refuseListedDestinationSchema(
               nextMalloyConfig.apiConnections,
               environment.listStorageDestinations(),
            );
            try {
               await repository.createConnection({
                  environmentId,
                  name: connectionName,
                  type: connection.type as ConnectionRecord["type"],
                  config: connection,
               });
            } catch (err) {
               if (
                  this.environmentStore.storageManager
                     .getCatalogDriver()
                     .isUniqueViolation(err)
               ) {
                  throw duplicate;
               }
               throw err;
            }
         });

         updateEnvironmentConnections(environment, nextMalloyConfig);
      });
      // A connection that lists a sync's schema may be the first to bring a landing pair; the syncs are the environment's own, so no other row is read.
      await environment.landSyncs(environment.syncs());

      logger.info(
         `Successfully added connection "${connection.name}" to environment "${environmentName}"`,
      );
   }

   public async updateConnection(
      environmentName: string,
      connectionName: string,
      connection: Partial<ApiConnection>,
   ): Promise<void> {
      await this.environmentStore.finishedInitialization;

      await assertEnvironmentWritable(
         this.environmentStore,
         environmentName,
         "updating a connection",
      );

      refuseNestedSyncs("Connection", [
         { ...connection, name: connectionName },
      ]);

      logger.info(
         `Updating connection "${connectionName}" in environment "${environmentName}"`,
      );

      const { environment, environmentId, repository } =
         await this.environmentRow(environmentName);
      await runEnvironmentConnectionUpdate(environment, async () => {
         // The stored row is read under the connection lock, so a
         // concurrent update's change, stored since, is merged rather than
         // overwritten with the row as it was before.
         const dbConnection = await this.connectionRow(
            repository,
            environmentId,
            environmentName,
            connectionName,
         );
         const existingConnections = environment.listApiConnections();

         // A caller cannot echo back a credential the response withheld, so an
         // omitted field must not clear it: mergeConnectionUpdate carries those
         // forward. An explicitly sent value wins, and sending an empty one is
         // how a credential is cleared.
         const updatedConnection = {
            ...mergeConnectionUpdate(
               dbConnection.config as ApiConnection,
               connection as ApiConnection,
            ),
            name: connectionName,
         };

         const updatedConnections = existingConnections.map(
            (conn: ApiConnection) =>
               conn.name === connectionName ? updatedConnection : conn,
         );

         // isUpdateConnectionRequest=true: DuckLake re-attaches with the new
         // catalog/storage settings rather than the persisted attach state.
         const nextMalloyConfig = buildEnvironmentMalloyConfig(
            updatedConnections,
            environment.metadata.location || "",
            true,
            {
               destinations: environment.listStorageDestinations(),
               environmentName: parseEnvironmentName(environmentName),
            },
         );
         await releasedOnFailure(nextMalloyConfig, async () => {
            refuseListedDestinationSchema(
               nextMalloyConfig.apiConnections,
               environment.listStorageDestinations(),
            );
            await repository.updateConnection(dbConnection.id, {
               type: updatedConnection.type as ConnectionRecord["type"],
               config: updatedConnection,
            });
         });

         updateEnvironmentConnections(environment, nextMalloyConfig);
      });
      await environment.landSyncs(environment.syncs());

      logger.info(
         `Successfully updated connection "${connectionName}" in environment "${environmentName}"`,
      );
   }

   public async deleteConnection(
      environmentName: string,
      connectionName: string,
   ): Promise<void> {
      await this.environmentStore.finishedInitialization;

      await assertEnvironmentWritable(
         this.environmentStore,
         environmentName,
         "deleting a connection",
      );

      logger.info(
         `Deleting connection "${connectionName}" from environment "${environmentName}"`,
      );

      const { environment, environmentId, repository } =
         await this.environmentRow(environmentName);
      const dbConnection = await this.connectionRow(
         repository,
         environmentId,
         environmentName,
         connectionName,
      );
      await runEnvironmentConnectionUpdate(environment, async () => {
         if (typeof environment.listApiConnections !== "function") {
            if (typeof environment.deleteConnection === "function") {
               await environment.deleteConnection(connectionName);
            }
            await repository.deleteConnection(dbConnection.id);
            return;
         }

         const deletedConnection =
            "getApiConnection" in environment &&
            typeof environment.getApiConnection === "function"
               ? environment.getApiConnection(connectionName)
               : dbConnection.config;
         const updatedConnections = environment
            .listApiConnections()
            .filter(
               (connection: ApiConnection) =>
                  connection.name !== connectionName,
            );
         const nextMalloyConfig = buildEnvironmentMalloyConfig(
            updatedConnections,
            environment.metadata.location || "",
            false,
            {
               destinations: environment.listStorageDestinations(),
               environmentName: parseEnvironmentName(environmentName),
            },
         );
         await releasedOnFailure(nextMalloyConfig, () =>
            repository.deleteConnection(dbConnection.id),
         );
         // Once the row is gone, so a failed delete leaves the file in place.
         const deleteConnectionFilesAfterRelease =
            await retireDeletedConnectionFile(
               environment,
               deletedConnection,
               connectionName,
            );

         updateEnvironmentConnections(
            environment,
            nextMalloyConfig,
            deleteConnectionFilesAfterRelease,
         );
      });

      logger.info(
         `Successfully deleted connection "${connectionName}" from environment "${environmentName}"`,
      );
   }
}

/**
 * Run the steps that adopt `config` (validation, persistence); when one
 * fails the candidate is released, so its connections (registered with the
 * session broker at build, a sessionLimit among them) leave with it.
 */
async function releasedOnFailure<T>(
   config: { releaseConnections: () => Promise<void> },
   steps: () => Promise<T>,
): Promise<T> {
   try {
      return await steps();
   } catch (error) {
      await config.releaseConnections().catch(() => undefined);
      throw error;
   }
}
