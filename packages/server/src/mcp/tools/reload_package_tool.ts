// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { McpServer } from "@modelcontextprotocol/server";
import { z } from "zod/v3";
import { logger } from "../../logger";
import type { PackageController } from "../../controller/package.controller";
import { buildMalloyUri } from "../handler_utils";
import { registerGuardedTool } from "../register_tool";
import { jsonResource } from "../tool_response";
import { withPackageLoadDeadline } from "../../service/sessions/package_load_deadline";

const reloadShape = {
   environmentName: z
      .string()
      .describe("Environment name, as list_packages returns it."),
   packageName: z
      .string()
      .describe("Package to reload, as list_packages returns it."),
};

/**
 * What a failed reload does, shared with MCP_INSTRUCTIONS so the two cannot
 * drift.
 *
 * SECURITY: interpolated into MCP_INSTRUCTIONS, delivered pre-authorization.
 * Keep it a static literal; never derive it from config or request data.
 */
export const RELOAD_FAILURE_IS_SAFE =
   "A reload that fails to compile leaves your files on disk alone and keeps serving the previously compiled model, returning the compile errors.";

/**
 * Which packages a reload recompiles from their files, shared with
 * MCP_INSTRUCTIONS so the two cannot drift.
 *
 * SECURITY: interpolated into MCP_INSTRUCTIONS, delivered pre-authorization.
 * Keep it a static literal; never derive it from config or request data.
 */
export const RELOAD_NEEDS_WATCH_MODE =
   'A package in a watched environment (--watch-env) is recompiled from your files. By default every other package is a published version, which is immutable: a reload answers it unchanged (mode "unchanged") and your edit is not applied. To ship an edit to one, bump the version in its publisher.json and publish it again.';

/** Said in the response when the reload found a published version. */
export const VERSION_RELOAD_UNCHANGED =
   "This package is a published version, which is immutable: the reload checked its tables for drift, and an edit to its files was not applied. To ship the edit, bump the version in its publisher.json and publish it again; to iterate on it, serve it from a watched environment (--watch-env).";

const RELOAD_DESCRIPTION = `Reload a package in a watched environment so edits to its model files on disk are picked up, making new or changed sources, views, and named queries resolvable by execute_query WITHOUT restarting the server. ${RELOAD_NEEDS_WATCH_MODE}

Receipt: a reload succeeds whether or not it saw your edit. sourceContentSha hashes the model, skill and workflow files (and the skillSets and workflows), so if you edited one of those and it is unchanged, the edit never reached the server. servedRevision also covers the schemas and the bound tables; both stay equal if nothing changed. Data, other publisher.json keys and retrieval settings are not hashed.

${RELOAD_FAILURE_IS_SAFE} compile_model at scope "package" first is the faster way to see diagnostics. It reports the compile, render-tag and dashboard findings a reload would, and what the load refuses or leaves unbuilt among the materialization annotations; every other package warning (storage, bound tables, explores, surface, discovery, deprecated .malloynb or #(filter), among others) appears only here.

## Parameters
- environmentName, packageName (required): the package to recompile. Use the names get_context returns.

## Behavior
A package an earlier release installed from a location with versioning off is re-fetched, overwriting on-disk edits.

## Response
A JSON object with a mode, the package name, sourceContentSha and servedRevision, any render-tag warnings, any exploresWarnings (unresolved curated-discovery entries), and materializationSummary. Mode "recompiled" recompiled your on-disk edits; "reinstalled" re-fetched over them; "unchanged" is a published version, with a message saying your edit was not applied. A hard compile error returns an error payload instead.`;

/**
 * Registers reload_package: recompiles a package from disk so a saved edit is
 * queryable by name without a restart.
 *
 * SECURITY: parity with the unauthenticated REST `?reload=true` path it wraps
 * (PackageController.getPackage). It returns only names and warnings, never row
 * data or the package's location.
 */
export function registerReloadPackageTool(
   mcpServer: McpServer,
   packageController: PackageController,
): void {
   registerGuardedTool(mcpServer, {
      name: "reload_package",
      description: RELOAD_DESCRIPTION,
      inputSchema: reloadShape,
      op: "reloadPackage",
      failed: "reload failed",
      uri: ({ environmentName, packageName }) =>
         buildMalloyUri(
            { environment: environmentName, package: packageName },
            "reloadPackage",
         ),
      identifier: ({ environmentName, packageName }) =>
         `${environmentName}/${packageName}`,
      logFields: ({ environmentName, packageName }) => ({
         environmentName,
         packageName,
      }),
      run: async ({ environmentName, packageName }, uri, extra) => {
         const startedAt = performance.now();
         logger.debug("[MCP Tool reloadPackage] Reloading package", {
            environmentName,
            packageName,
         });
         // One deadline from the call's arrival to the commit, which the
         // client's cancelling the call (or going away) also cancels.
         const {
            metadata: pkg,
            operational,
            mode,
            materializationSummary,
         } = await withPackageLoadDeadline(
            packageName,
            () =>
               packageController.reloadPackage(
                  environmentName,
                  packageName,
                  "mcp",
               ),
            { ...(extra?.signal && { disconnect: extra.signal }), startedAt },
         );

         const payload = {
            // "recompiled" recompiled the tree on disk; "reinstalled"
            // re-fetched it, so on-disk edits are gone. Only this says which.
            mode,
            // A version answers a reload as a success, so an agent that just
            // edited a file is told the edit went nowhere.
            ...(mode === "unchanged" && { message: VERSION_RELOAD_UNCHANGED }),
            name: pkg.name,
            // A reload succeeds whether or not it saw the caller's edit; an unchanged sha on a hashed file is the signal.
            ...(operational.sourceContentSha !== undefined && {
               sourceContentSha: operational.sourceContentSha,
            }),
            ...(operational.servedRevision !== undefined && {
               servedRevision: operational.servedRevision,
            }),
            ...(pkg.description !== undefined && {
               description: pkg.description,
            }),
            ...(pkg.warnings !== undefined &&
               pkg.warnings.length > 0 && {
                  warnings: pkg.warnings,
               }),
            // An explores entry that did not resolve to a model, so a
            // mistyped explores edit is not silently swallowed.
            ...(pkg.exploresWarnings !== undefined &&
               pkg.exploresWarnings.length > 0 && {
                  exploresWarnings: pkg.exploresWarnings,
               }),
            // Each materialized item's state and whether it serves, so an
            // edit that leaves one refused or answered live is seen here.
            ...(materializationSummary && { materializationSummary }),
         };

         return jsonResource(uri, payload);
      },
   });
}
