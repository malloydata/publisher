// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * DEPRECATED: the main API's storage-destination routes, the table listing and
 * file cleanup an orchestrator's garbage collection used. The admin API's
 * catalog resources replace them (admin-api-doc.yaml: GET and DELETE
 * `/catalogs/{c}/schemas/{s}/tables[/{t}]`, and DELETE `/catalogs/{c}/snapshots`).
 * Every response carries `Deprecation: true`, and every request is counted.
 * Removing them is deleting this module, its controller, and the one call in
 * routes/api.ts.
 * deprecation:storage-destination-routes
 */

import type express from "express";
import type { StorageDestinationController } from "../controller/storage_destination.controller";
import { markDeprecated } from "../deprecations/notes";
import { apiRoute } from "./json_route";

export function registerStorageDestinationRoutes(
   app: express.Express,
   apiPrefix: string,
   controller: StorageDestinationController,
): void {
   const destination = `${apiPrefix}/environments/:environmentName/storageDestinations/:destinationName`;
   const before = [markDeprecated("storage_destination_routes")];

   app.get(
      `${destination}/schemas/:schemaName/tables`,
      ...before,
      apiRoute((req) =>
         controller.listTables(
            req.params.environmentName,
            req.params.destinationName,
            req.params.schemaName,
         ),
      ),
   );
   app.post(
      `${destination}/fileCleanups`,
      ...before,
      apiRoute(
         (req) =>
            controller.createFileCleanup(
               req.params.environmentName,
               req.params.destinationName,
               req.body ?? {},
            ),
         { status: 201 },
      ),
   );
}
