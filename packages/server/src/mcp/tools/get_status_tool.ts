// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { McpServer } from "@modelcontextprotocol/server";
import type { components } from "../../api";
import type {
   ServerStatusBody,
   StatusReader,
} from "../../service/environment_ports";
import { buildMalloyUri } from "../handler_utils";
import { registerGuardedTool } from "../register_tool";
import { jsonResource, jsonToolError } from "../tool_response";
import {
   inPackageScope,
   packageNotFoundDetails,
   type PackageUrlScope,
} from "../package_scope";

const GET_STATUS_DESCRIPTION = `Report the server's health: its state and every configured package or environment that failed to load or serves a stale model. The only MCP surface showing a load failure: call it before concluding a package is empty or missing, and after a model edit whose reload you did not run yourself.

## Response
A JSON object with:
- operationalState: "initializing" | "serving" | "throttled" | "draining".
- initialized: whether startup finished.
- version: this server's release version.
- bootId: new on each restart.
- environments: each environment's packages, each with a status of {serving, loading} (both while a reload serves). A package loading for the first time is not listed (REST: includeLoading=true).
- environments[].materialization: per materializing package, { package, mode, counts by state, notServed }.
- materializationScheduler: the standalone scheduler, {enabled: false} when none runs; else its sweep interval, maxRuns, the runs it has in flight, and its schedules counted by state (armed, due, held, stuck, disarmed; failing overlaps them). A package's own read carries its schedule's state and why.
- emptyReason (only when no config was found at startup or the --config path was missing): why, and the path checked; the server still reports serving.
- initError (only when startup failed): why. The server stays "initializing" and never serves; usually an unwritable server root (publisher.db) or an unset \${VAR} in the config's environments. A load failure is under loadErrors instead.
- loadErrors (only present when something failed): entries of {environment, package?, message, stale?, transient?}. WITHOUT stale: the package (or whole environment, when package is absent) did not load and is missing from environments, a failed package add included. WITH stale: true: the package IS serving, but not from its current state; the message says why (often a reload that failed to compile: fix the file and reload_package). transient: true: the database refused (or a DuckDB instance is being replaced, or a DuckLake catalog is lost), not a model fault.
- unrecoverable (only when something is down): {environment, kind: "connection" | "destination" | "package", name, versionId?} entries that answer 503 CONNECTION_UNRECOVERABLE until a restart. Do not retry; ask the user to restart a local server.

No loadErrors key means everything configured loaded and nothing is stale; no unrecoverable key means nothing is held down.`;

type StatusPackage = NonNullable<
   components["schemas"]["ServerStatusEnvironment"]["packages"]
>[number];

/**
 * Each package's materialization counts by state, from its `/status`
 * digest; packages that materialize nothing are left out.
 */
function materializationCounts(packages: readonly StatusPackage[]) {
   return packages.flatMap((pkg) => {
      const digest = pkg.materializationDigest;
      if (!digest || pkg.name === undefined) return [];
      return [
         {
            package: pkg.name,
            ...(pkg.versionId ? { versionId: pkg.versionId } : {}),
            mode: digest.mode,
            counts: digest.counts,
            // Named and hidden alike: a count names nothing.
            notServed: digest.notServed.length + digest.hiddenNotServed,
         },
      ];
   });
}

/**
 * Registers get_status: GET /api/v0/status reduced to what an agent needs to
 * judge health. Without it an agent cannot tell an empty package from one that
 * failed to load, and a failed watch-mode recompile is invisible over MCP.
 *
 * SECURITY: parity with the unauthenticated REST /status, minus detail: names,
 * states and already-redacted load errors, never connection attributes or rows.
 *
 * With `scope` (a package URL), it reports only that package: its
 * environment's entry with only that package in it, the load errors for that
 * package or its whole environment, and the connections and destinations
 * held down in that environment, with that package's own sandbox. Once the
 * server has initialized, a package it neither serves, loads nor failed to
 * load answers not found, as `list_packages` does. A package on its first
 * load is named in its environment's `loading`, not `packages`.
 */
export function registerGetStatusTool(
   mcpServer: McpServer,
   environmentStore: StatusReader,
   scope?: PackageUrlScope,
): void {
   registerGuardedTool(mcpServer, {
      name: "get_status",
      description: GET_STATUS_DESCRIPTION,
      inputSchema: {},
      op: "getStatus",
      failed: "status failed",
      uri: () => buildMalloyUri({}, "getStatus"),
      identifier: () => "server",
      run: async (_params, uri) => {
         // On a package URL, one snapshot with first loads in it, so the
         // not-found check and the body agree.
         const status = await environmentStore.getStatus({
            includeLoading: scope !== undefined,
         });
         if (scope && !scopedPackageKnown(status, scope)) {
            return jsonToolError(
               uri,
               packageNotFoundDetails(
                  scope,
                  scopedEnvironmentServed(status, scope),
               ),
            );
         }
         const loadErrors = status.loadErrors?.filter((e) =>
            inPackageScope(scope, e.environment, e.package),
         );
         // A connection or destination belongs to the environment, so it
         // stays. A `package` entry is that package's own sandbox: only the
         // URL's package is kept.
         const unrecoverable = status.unrecoverable?.filter((u) =>
            inPackageScope(
               scope,
               u.environment,
               u.kind === "package" ? u.name : undefined,
            ),
         );
         const payload = {
            operationalState: status.operationalState,
            initialized: status.initialized,
            version: status.version,
            bootId: status.bootId,
            environments: status.environments
               .filter((environment) => inPackageScope(scope, environment.name))
               .map((environment) => {
                  const packages = (environment.packages ?? []).filter((pkg) =>
                     inPackageScope(scope, environment.name, pkg.name),
                  );
                  const materialization = materializationCounts(packages);
                  // Only a package URL's snapshot has first loads in it. A
                  // reload is loading too, but its copy serves.
                  const firstLoad = (pkg: StatusPackage) =>
                     pkg.status?.loading === true &&
                     pkg.status.serving === false;
                  const names = (list: StatusPackage[]) =>
                     // Optional in the schema but always set by listPackages;
                     // filtered rather than emitted as a null.
                     list
                        .map((pkg) => pkg.name)
                        .filter((name): name is string => name !== undefined);
                  const loading = names(packages.filter(firstLoad));
                  return {
                     name: environment.name,
                     packages: names(packages.filter((pkg) => !firstLoad(pkg))),
                     ...(loading.length > 0 && { loading }),
                     ...(materialization.length > 0 && { materialization }),
                  };
               }),
            ...(!scope &&
               status.materializationScheduler !== undefined && {
                  materializationScheduler: status.materializationScheduler,
               }),
            ...(status.emptyReason !== undefined && {
               emptyReason: status.emptyReason,
            }),
            ...(status.initError !== undefined && {
               initError: status.initError,
            }),
            ...(loadErrors !== undefined &&
               loadErrors.length > 0 && { loadErrors }),
            ...(unrecoverable !== undefined &&
               unrecoverable.length > 0 && { unrecoverable }),
         };
         return jsonResource(uri, payload);
      },
   });
}

/** Whether `scope`'s environment is served, or failed to load: a package URL naming one that is neither is no environment's. */
export function scopedEnvironmentServed(
   status: ServerStatusBody,
   scope: PackageUrlScope,
): boolean {
   return (
      status.environments.some(
         (environment) => environment.name === scope.environment,
      ) ||
      (status.loadErrors ?? []).some((e) => e.environment === scope.environment)
   );
}

/**
 * Whether the server knows the package URL's package: it serves it, is
 * loading it, failed to load it or its environment, or has not finished
 * starting and so cannot say yet. `status` must be read with
 * `includeLoading`, or a first load reads as unknown. `list_packages` asks
 * the same question, so the two answer not found alike.
 */
export function scopedPackageKnown(
   status: ServerStatusBody,
   scope: PackageUrlScope,
): boolean {
   if (!status.initialized) return true;
   const listed = status.environments.some(
      (environment) =>
         environment.name === scope.environment &&
         (environment.packages ?? []).some((pkg) => pkg.name === scope.package),
   );
   const failed = (status.loadErrors ?? []).some(
      (e) =>
         e.environment === scope.environment &&
         (e.package === undefined || e.package === scope.package),
   );
   return listed || failed;
}
