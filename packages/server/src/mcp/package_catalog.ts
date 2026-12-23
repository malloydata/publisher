// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { components } from "../api";
import { redactSecrets } from "../redaction";
import type { EnvironmentCatalog } from "../service/server_root/environment_ports";
import { logger } from "../logger";
import { parseEnvironmentName } from "../service/core/identity";

/** One package as the catalog reports it: its stored record, never what is in memory. */
interface CatalogPackage {
   name: string;
   description?: string;
   /** How its last compile ended; absent when none has a result yet. */
   lastCompile?: components["schemas"]["PackageLastCompile"];
   /** Present while its last compile could not read the database. */
   lastReadFailure?: components["schemas"]["PackageLastReadFailure"];
   /** Its first publish failed, so it has nothing to serve. */
   neverPublished: boolean;
}

/** One environment and its packages. */
export interface CatalogEnvironment {
   name: string;
   /** Its packages could not be listed: `packages` is empty because the read failed. */
   error?: string;
   packages: CatalogPackage[];
}

/**
 * Every environment this server serves and the packages in each, as the REST
 * package lists answer them, a package that does not compile included.
 * `list_packages` returns it; `get_context` lists from it when a call names
 * no package. `get_status` reports what is loaded, loading or stale.
 */
export async function readPackageCatalog(
   environmentStore: EnvironmentCatalog,
): Promise<CatalogEnvironment[]> {
   const environments = await environmentStore.listEnvironments();
   const results: CatalogEnvironment[] = [];
   for (const env of environments) {
      const name = env.name;
      if (!name) continue;
      try {
         const environment = await environmentStore.getEnvironment(
            parseEnvironmentName(name),
            false,
         );
         const records = await environment.packageRecords();
         results.push({
            name,
            packages: records.map(({ entry, neverPublished }) => ({
               name: entry.name,
               ...(entry.description ? { description: entry.description } : {}),
               ...(entry.lastCompile ? { lastCompile: entry.lastCompile } : {}),
               ...(entry.lastReadFailure
                  ? { lastReadFailure: entry.lastReadFailure }
                  : {}),
               neverPublished,
            })),
         });
      } catch (error) {
         // One unreachable environment must not hide the others, but must be
         // reported too: an empty list would read as an empty environment.
         const message = error instanceof Error ? error.message : String(error);
         logger.warn("[MCP] listing an environment's packages failed", {
            environmentName: name,
            error: message,
         });
         results.push({
            name,
            error: redactSecrets(message),
            packages: [],
         });
      }
   }
   return results;
}
