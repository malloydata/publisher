// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { assertEnvironmentWritable } from "./logs/builtin_environment";
import { components } from "../api";
import { ConnectionNotFoundError } from "../errors";
import { logger } from "../logger";
import { buildEnvironmentMalloyConfig } from "./connection";
import { mergeConnectionUpdate } from "./connection_public_view";
import { refuseListedDestinationSchema } from "./destination_overlap";
import { refuseResolvedOverlap } from "./catalog_default_schema";
import { connectionDialectOf } from "./dialects";
import type { ConnectionAdmin } from "./environment_ports";
import { parseEnvironmentName } from "./identity";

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

   public async getConnection(environmentName: string, connectionName: string) {
      await this.environmentStore.finishedInitialization;

      const repository = this.environmentStore.storageManager.getRepository();
      const dbEnvironment =
         await repository.getEnvironmentByName(environmentName);

      if (!dbEnvironment) {
         throw new Error(
            `Environment "${environmentName}" not found in database`,
         );
      }

      const dbConnection = await repository.getConnectionByName(
         dbEnvironment.id,
         connectionName,
      );

      if (!dbConnection) {
         throw new ConnectionNotFoundError(
            `Connection "${connectionName}" not found in environment "${environmentName}"`,
         );
      }

      return { dbEnvironment, dbConnection, repository };
   }

   public async addConnection(
      environmentName: string,
      connectionName: string,
      payload: ApiConnection,
   ): Promise<void> {
      // Stored under the name the caller addressed (the controller refuses a
      // body naming another).
      const connection: ApiConnection = { ...payload, name: connectionName };
      await this.environmentStore.finishedInitialization;

      await assertEnvironmentWritable(
         this.environmentStore,
         environmentName,
         "adding a connection",
      );

      logger.info(
         `Adding connection "${connectionName}" to environment "${environmentName}"`,
      );

      const repository = this.environmentStore.storageManager.getRepository();
      const dbEnvironment =
         await repository.getEnvironmentByName(environmentName);

      if (!dbEnvironment) {
         throw new Error(
            `Environment "${environmentName}" not found in database`,
         );
      }

      const existingDbConn = await repository.getConnectionByName(
         dbEnvironment.id,
         connectionName!,
      );

      if (existingDbConn) {
         throw new Error(
            `Connection "${connectionName}" already exists in environment "${environmentName}".`,
         );
      }

      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      await runEnvironmentConnectionUpdate(environment, async () => {
         const existingConnections = environment.listApiConnections();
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
            await refuseResolvedOverlap(
               nextMalloyConfig.apiConnections,
               environment.listStorageDestinations(),
               parseEnvironmentName(environmentName),
            );
            await this.environmentStore.addConnection(
               connection,
               dbEnvironment.id,
               repository,
            );
         });

         updateEnvironmentConnections(environment, nextMalloyConfig);
      });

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

      logger.info(
         `Updating connection "${connectionName}" in environment "${environmentName}"`,
      );

      const { dbEnvironment, dbConnection, repository } =
         await this.getConnection(environmentName, connectionName);

      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      await runEnvironmentConnectionUpdate(environment, async () => {
         const existingConnections = environment.listApiConnections();

         // A caller cannot echo back a credential the response withheld, so an
         // omitted field must not clear it: mergeConnectionUpdate carries those
         // forward. An explicitly sent value wins, and sending an empty one is
         // how a credential is cleared.
         const updatedConnection = {
            ...mergeConnectionUpdate(
               dbConnection.config as ApiConnection,
               connection,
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
            await refuseResolvedOverlap(
               nextMalloyConfig.apiConnections,
               environment.listStorageDestinations(),
               parseEnvironmentName(environmentName),
            );
            await this.environmentStore.updateConnection(
               updatedConnection,
               dbEnvironment.id,
               repository,
            );
         });

         updateEnvironmentConnections(environment, nextMalloyConfig);
      });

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

      const { dbConnection, repository } = await this.getConnection(
         environmentName,
         connectionName,
      );

      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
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
