// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Connection } from "@malloydata/malloy";
import type { components } from "../api";
import {
   buildEnvironmentMalloyConfig,
   type InternalConnection,
} from "../service/connections/connection";
import { logger } from "../logger";

type ApiConnection = components["schemas"]["Connection"];
type ApiConnectionAttributes = components["schemas"]["ConnectionAttributes"];

/**
 * A set of environment connections, each looked up once with its attributes
 * filled in: the connections a spec reads, built as an environment builds
 * them.
 */
export async function createEnvironmentConnections(
   connections: ApiConnection[] = [],
   environmentPath: string = "",
   isUpdateConnectionRequest: boolean = false,
): Promise<{
   malloyConnections: Map<string, Connection>;
   apiConnections: InternalConnection[];
   releaseConnections: () => Promise<void>;
}> {
   const connectionMap = new Map<string, Connection>();
   const environmentConfig = buildEnvironmentMalloyConfig(
      connections,
      environmentPath,
      isUpdateConnectionRequest,
   );

   for (const connection of environmentConfig.apiConnections) {
      if (!connection.name) continue;
      logger.info(`Adding connection ${connection.name}`, {
         type: connection.type,
      });
      const malloyConnection =
         await environmentConfig.malloyConfig.connections.lookupConnection(
            connection.name,
         );
      connection.attributes = getConnectionAttributes(malloyConnection);
      connectionMap.set(connection.name, malloyConnection);
   }

   return {
      malloyConnections: connectionMap,
      apiConnections: environmentConfig.apiConnections,
      releaseConnections: environmentConfig.releaseConnections,
   };
}

function getConnectionAttributes(
   connection: Connection,
): ApiConnectionAttributes {
   let canStream = false;
   try {
      canStream = connection.canStream();
   } catch {
      // pass
   }
   return {
      dialectName: connection.dialectName,
      isPool: connection.isPool(),
      canPersist: connection.canPersist(),
      canStream: canStream,
   };
}
