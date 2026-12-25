// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { McpServer } from "@modelcontextprotocol/server";
import type {
   EnvironmentCatalog,
   StatusReader,
} from "../../service/server_root/environment_ports";
import { scopedEnvironmentServed, scopedPackageKnown } from "./get_status_tool";
import { compareNamesIgnoringCase } from "../../compare_text";
import {
   type CatalogEnvironment,
   readPackageCatalog,
} from "../package_catalog";
import { buildMalloyUri } from "../handler_utils";
import { registerGuardedTool } from "../register_tool";
import { jsonResource, jsonToolError } from "../tool_response";
import {
   inPackageScope,
   packageNotFoundDetails,
   type PackageUrlScope,
} from "../package_scope";

const LIST_ENVIRONMENTS_DESCRIPTION = `List what this Publisher serves: every environment, and the packages in each, alphabetically.

Call this when you do not already know an environment and package name, or to see a package that does not compile. get_context with no arguments lists the same names; never guess them.

Each package reports \`name\`, its \`description\` where it has one, and \`lastCompile\`: \`result\` (\`succeeded\` or \`failed\`), \`finishedAt\` and, when it failed, \`error\` with the \`message\` and any \`codes\`. No \`lastCompile\` means there is no result yet. \`lastReadFailure\` is there while the last compile could not read the database (a wrong table name, wrong SQL, a refused login, an outage): \`lastCompile\` is then the result before it, and the database's error is in get_status, or, for a first publish, only in its answer. A failed package may still answer from the model compiled before; fix the model and call reload_package. This list is the stored record: get_status says what is loaded, loading or serving an older model now, and names a package whose files could not be fetched.

An environment carries \`error\` when its packages could not be listed at all, so its \`packages\` is empty because the listing FAILED, not because the environment is empty. Without that field the two are the same payload. Report the error rather than telling the user there is nothing there.

Takes no arguments.`;

/**
 * The environment and package catalog, which supplies the names `get_context`'s
 * required `scopes` need.
 *
 * It answers the stored record, a package that does not compile included, so
 * it never varies with what is loaded; get_status reports that.
 *
 * Alphabetical, ignoring case, as get_context lists: environments by name,
 * and each environment's packages by name.
 *
 * With `scope` (a package URL), it lists only that package. It answers not found only when neither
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
         const catalog = await readPackageCatalog(environmentStore);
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
                     .sort((a, b) => compareNamesIgnoringCase(a.name, b.name))
                     .map(({ neverPublished: _, ...pkg }) => pkg),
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
