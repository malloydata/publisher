// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { ServerApiSettings } from "./config";
import { settings } from "./settings";

/**
 * Throws when the settings contradict which APIs the config enables
 * (`role`, `adminApiEnabled`; config.ts). The admin API's catalog
 * credential reaches every catalog in its catalog database, so a deployment that
 * serves other people's environments turns the admin API off, and one that holds
 * the credential is `role: admin` or runs syncs (`sync.command`, which commits
 * through it); a setting that says otherwise refuses to start rather than
 * running what was turned off.
 */
export function assertServerApis(apis: ServerApiSettings): void {
   const { role, adminApiEnabled, declaresEnvironments } = apis;
   if (role === "admin" && !adminApiEnabled) {
      throw new Error(
         "role is admin and adminApiEnabled is false, so there is nothing to run.",
      );
   }
   // A build runner holds the host's credentials for one build, and the admin
   // API's catalog credential reaches every catalog: the two never share a process.
   if (role === "build" && adminApiEnabled && settings.isSet("admin.port")) {
      throw new Error(
         "role is build and PUBLISHER_ADMIN_PORT is set with adminApiEnabled on, so the admin API would run beside a build: set adminApiEnabled to false.",
      );
   }
   // A sync's commit goes through the catalog credential, so a process that runs syncs holds it without the API.
   const commitsSyncs = (settings.get("sync.command") ?? []).length > 0;
   if (
      role === "build" &&
      settings.isSet("admin.catalogDatabase") &&
      !commitsSyncs
   ) {
      throw new Error(
         "role is build and PUBLISHER_ADMIN_CATALOG_DATABASE is set without sync.command: a build runner holds the catalog credential only to commit a sync's tables.",
      );
   }
   if (!adminApiEnabled) {
      const adminSettings = [
         settings.isSet("admin.port") ? "PUBLISHER_ADMIN_PORT" : undefined,
         settings.isSet("admin.catalogDatabase") && !commitsSyncs
            ? "PUBLISHER_ADMIN_CATALOG_DATABASE"
            : undefined,
      ].filter((name) => name !== undefined);
      if (adminSettings.length > 0) {
         throw new Error(
            `adminApiEnabled is false, but ${adminSettings.join(" and ")} ${adminSettings.length > 1 ? "are" : "is"} set.${adminSettings.includes("PUBLISHER_ADMIN_CATALOG_DATABASE") ? " Without the admin API only a process with sync.command set may hold it." : ""}`,
         );
      }
   }
   if (role === "admin") {
      if (!settings.isSet("admin.port")) {
         throw new Error(
            "role is admin, so only the admin API runs, and PUBLISHER_ADMIN_PORT is required.",
         );
      }
      if (declaresEnvironments) {
         throw new Error(
            "role is admin, so no environments are loaded, but the config declares some.",
         );
      }
   }
}

/** Startup notices for settings the role leaves unused; none is a refusal. */
export function roleWarnings(role: ServerApiSettings["role"]): string[] {
   return role === "build" && settings.isSet("mcp.port")
      ? [
           "role is build, which binds no MCP server, so PUBLISHER_MCP_PORT is not used.",
        ]
      : [];
}
