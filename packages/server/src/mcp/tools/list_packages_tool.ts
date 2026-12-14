// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import type {
   EnvironmentCatalog,
   StatusReader,
} from "../../service/environment_ports";
import { scopedEnvironmentServed, scopedPackageKnown } from "./get_status_tool";
import { compareNamesIgnoringCase } from "../../compare_text";
import {
   type CatalogEnvironment,
   readPackageCatalog,
} from "../../retrieval/model/package_catalog";
import { buildMalloyUri } from "../handler_utils";
import { registerGuardedTool } from "../register_tool";
import { jsonResource, jsonToolError } from "../tool_response";
import {
   inPackageScope,
   packageNotFoundDetails,
   type PackageUrlScope,
} from "../package_scope";

const LIST_ENVIRONMENTS_DESCRIPTION = `List what this Publisher serves: every environment, and the packages in each, alphabetically.

Call this when you do not already know an environment and package name, or to see a package that failed to load. get_context with no arguments lists the same names; never guess them.

Each package reports \`name\`, its \`description\` where it has one, and two health facts that are otherwise invisible:
- \`error\` with no \`stale\`: the package FAILED to load. It is not queryable, and it would otherwise simply be missing, which reads as "does not exist".
- \`error\` with \`stale: true\`: the package IS serving and answering, but its most recent reload failed to compile, so its names and any numbers you get from it come from the model compiled BEFORE that save. Fix the model and call reload_package.

An environment carries \`error\` on the same terms: its packages could not be listed at all (an unreachable store, expired credentials), so its \`packages\` is empty because the listing FAILED, not because the environment is empty. Without that field the two are the same payload. Report the error rather than telling the user there is nothing there.

Takes no arguments.`;

/**
 * The environment and package catalog, which supplies the names `get_context`'s
 * required `scopes` need.
 *
 * A package that failed to load is absent from a plain listing, which reads as
 * "does not exist"; reporting it with its error is the only place outside
 * get_status that shows it is broken.
 *
 * Alphabetical, ignoring case, as get_context lists: environments by name,
 * and each environment's packages by name, those that failed among the rest.
 *
 * With `scope` (a package URL), it lists only that package, marked
 * `loading: true` on its first load. It answers not found only when neither
 * the catalog nor `get_status`'s check (`scopedPackageKnown`) knows the
 * package, so the two tools answer not found alike.
 */
export function registerListPackagesTool(
   mcpServer: McpServer,
   environmentStore: EnvironmentCatalog & StatusReader,
   scope?: PackageUrlScope,
): void {
   registerGuardedTool(mcpServer, {
      name: "list_packages",
      description: LIST_ENVIRONMENTS_DESCRIPTION,
      inputSchema: {},
      op: "listPackages",
      failed: "listing failed",
      uri: () => buildMalloyUri({}, "list-environments"),
      identifier: () => "environments",
      errorPayload: { environments: [] },
      run: async (_params, uri) => {
         // On a package URL, loading packages too: one on its first load is
         // listed with `loading: true`, not answered as an empty environment.
         const catalog = await readPackageCatalog(environmentStore, {
            includeLoading: scope !== undefined,
         });
         if (scope && !scopedPackageListed(catalog, scope)) {
            const status = await environmentStore.getStatus({
               includeLoading: true,
            });
            if (!scopedPackageKnown(status, scope)) {
               return jsonToolError(
                  uri,
                  packageNotFoundDetails(
                     scope,
                     catalog.some((env) => env.name === scope.environment) ||
                        scopedEnvironmentServed(status, scope),
                  ),
                  { environments: [] },
               );
            }
         }
         return jsonResource(uri, {
            environments: catalog
               .filter((env) => inPackageScope(scope, env.name))
               .map((env) => ({
                  ...env,
                  packages: env.packages
                     .filter((pkg) => inPackageScope(scope, env.name, pkg.name))
                     .sort((a, b) => compareNamesIgnoringCase(a.name, b.name)),
               }))
               .sort((a, b) => compareNamesIgnoringCase(a.name, b.name)),
         });
      },
   });
}

/**
 * Whether the catalog lists the package URL's package, or could not say: an
 * environment whose packages could not be listed carries its own `error`.
 */
function scopedPackageListed(
   catalog: CatalogEnvironment[],
   scope: PackageUrlScope,
): boolean {
   const environment = catalog.find((env) => env.name === scope.environment);
   if (environment === undefined) return false;
   return (
      environment.error !== undefined ||
      environment.packages.some((pkg) => pkg.name === scope.package)
   );
}
