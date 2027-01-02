// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `role: admin` (server_apis.ts): only the admin listener. No main
// API, no MCP, and no environment store, so the process that holds the catalog
// credential has nothing of anyone's to serve.
import "./instrumentation";
import { assertDuckDBResourceConfig } from "../config";
import {
   markReady,
   registerSignalHandlers,
   setTelemetryShutdown,
} from "../service/server_root/health";
import { getPrometheusMetricsHandler, shutdownSDK } from "./instrumentation";
import { logger } from "../logger";
import { logListening, longTimeouts } from "./listen";
import { configuredBearerTokens, logListenerAuthState } from "../listener_auth";
import { createAdminApp, resolveAdminAllowedHosts } from "../routes/admin";
import {
   CatalogAdmin,
   catalogAdminConfig,
} from "../service/admin/catalog_admin";
import { removeStaleBuildDirs } from "../service/materialization";
import { settings } from "../settings";

// assertServerApis has already required the port.
const ADMIN_PORT = settings.get("admin.port")!;
const ADMIN_HOST = settings.get("admin.host");
// Before the catalog and build directories open, so a bad entry fails startup with nothing touched.
const ALLOWED_HOSTS = resolveAdminAllowedHosts(
   ADMIN_HOST,
   settings.get("admin.allowedHosts"),
);
// Loads open DuckDB sessions with these limits, so a bad value fails startup, not every load.
assertDuckDBResourceConfig();
const CATALOG_CONFIG = catalogAdminConfig();
const catalogs = CATALOG_CONFIG
   ? new CatalogAdmin(CATALOG_CONFIG, "admin-only")
   : null;

removeStaleBuildDirs();

logListenerAuthState(configuredBearerTokens(), "the admin listener");

// The only listener, so the only place the process's metrics can be scraped.
const adminApp = createAdminApp(catalogs, null, {
   metrics: getPrometheusMetricsHandler(),
   allowedHosts: ALLOWED_HOSTS,
});

const adminServer = adminApp.listen(
   ADMIN_PORT,
   ADMIN_HOST,
   function (this: import("net").Server) {
      logListening("Admin server", this, ADMIN_HOST, ADMIN_PORT);
      // Nothing to load: ready once the listener is up.
      markReady();
   },
);
adminServer.on("error", (error: NodeJS.ErrnoException) => {
   logger.error(
      error.code === "EADDRINUSE"
         ? `Port ${ADMIN_PORT} in use; pass --admin-port <n>`
         : `Admin listener failed on port ${ADMIN_PORT}: ${error.message}`,
   );
   process.exit(1);
});
longTimeouts(adminServer, settings.get("admin.requestTimeoutMs"));

setTelemetryShutdown(shutdownSDK);
registerSignalHandlers(
   null,
   null,
   settings.get("shutdown.drainDurationSeconds"),
   settings.get("shutdown.gracefulCloseTimeoutSeconds"),
   [adminServer],
);
