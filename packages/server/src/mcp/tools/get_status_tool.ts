// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import type { components } from "../../api";
import type { StatusReader } from "../../service/environment_ports";
import { buildMalloyUri } from "../handler_utils";
import { registerGuardedTool } from "../register_tool";
import { jsonResource } from "../tool_response";

const GET_STATUS_DESCRIPTION = `Report the server's health: its operational state and every configured package or environment that failed to load or is serving a stale model. This is the only MCP surface where a load failure is visible, so call it before concluding a package is empty or missing, and after a model edit whose reload you did not run yourself (e.g. you rely on watch mode).

## Response
A JSON object with:
- operationalState: "initializing" | "serving" | "throttled" | "draining".
- initialized: whether startup finished.
- version: this server's release version.
- environments: each environment's name with the packages serving there, each carrying a status of {serving, loading}; a package reloading while it serves reports both. A package loading here for the first time is not listed (the REST endpoint lists it on request, with includeLoading=true).
- environments[].materialization: per materializing package, { package, mode, counts by state, notServed }.
- emptyReason (only present when the server found no config at startup, or the --config path was missing): why environments is empty, and the path it checked. The server still reports serving in that state.
- initError (only present when startup failed): why. The server stays at "initializing" and never serves; the cause is usually a server root it cannot write (publisher.db), or a \${VAR} in the config file's environments that is not set. A package or environment that failed to load is under loadErrors instead.
- loadErrors (only present when something failed): entries of {environment, package?, message, stale?, transient?}. WITHOUT stale: the package (or whole environment, when package is absent) did not load and is missing from environments, a failed package add included. WITH stale: true: the package IS serving, but not from its current state; the message says why (often a reload that failed to compile: fix the file and reload_package). transient: true: the database refused (or a DuckDB instance is being replaced, or a DuckLake catalog is lost), not a model fault.
- unrecoverable (only present when something is down): entries of {environment, kind: "connection" | "destination", name}, each a connection or storage destination that answers 503 CONNECTION_UNRECOVERABLE until the server restarts. Do not retry or rewrite the query; its other connections are unaffected. A supervised server restarts on /health/liveness?strict=true; a local or npx server must be restarted by hand, so ask the user to.

No loadErrors key means everything configured loaded and nothing is stale.`;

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
 */
export function registerGetStatusTool(
   mcpServer: McpServer,
   environmentStore: StatusReader,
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
         const status = await environmentStore.getStatus();
         const payload = {
            operationalState: status.operationalState,
            initialized: status.initialized,
            version: status.version,
            environments: status.environments.map((environment) => {
               const materialization = materializationCounts(
                  environment.packages ?? [],
               );
               return {
                  name: environment.name,
                  // Optional in the schema but always set by listPackages;
                  // filtered rather than emitted as a null.
                  packages: (environment.packages ?? [])
                     .map((pkg) => pkg.name)
                     .filter((name): name is string => name !== undefined),
                  ...(materialization.length > 0 && { materialization }),
               };
            }),
            ...(status.emptyReason !== undefined && {
               emptyReason: status.emptyReason,
            }),
            ...(status.initError !== undefined && {
               initError: status.initError,
            }),
            ...(status.loadErrors !== undefined && {
               loadErrors: status.loadErrors,
            }),
            ...(status.unrecoverable !== undefined && {
               unrecoverable: status.unrecoverable,
            }),
         };
         return jsonResource(uri, payload);
      },
   });
}
