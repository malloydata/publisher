// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The main API's Express app: every middleware and route table in the order
 * `main_server.ts` serves them, built from the controllers it is handed so a
 * test mounts exactly what production mounts. The order is load-bearing (see
 * the comments below and `main_app.spec.ts`).
 */

import bodyParser from "body-parser";
import cors from "cors";
import express from "express";
import { createProxyMiddleware } from "http-proxy-middleware";
import * as path from "path";
import { MAX_OVERLAY_BYTES } from "../constants";
import { frameAncestorsMiddleware } from "./frame_ancestors";
import { loopbackHostGuard } from "./host_origin_guard";
import {
   drainingGuard,
   registerHealthEndpoints,
} from "../service/server_root/health";
import { httpMetricsMiddleware } from "../http_metrics";
import {
   legacyPackageNameBodyMiddleware,
   legacyPackageNameMiddleware,
} from "./legacy_package_name";
import {
   configuredBearerTokens,
   listenerAuthMiddleware,
   metricsOpen,
} from "../listener_auth";
import { loggerMiddleware } from "../logger";
import { rateLimitMiddleware } from "./rate_limit";
import { settings, type SettingValue } from "../settings";
import { registerLegacyRoutes } from "./server-old";
import { isOverlayRoute } from "../service/compile/request_overlay";
import type { AppServices } from "./app_services";
import { registerApiRoutes } from "./api";
import {
   registerDataAppListRoute,
   registerDataAppStaticRoutes,
} from "./data_apps";
import { unhandledErrorMiddleware } from "./json_route";
import { buildRoleGuard } from "./role_guard";
import { registerSpaFallback } from "./spa";
import { startingGuard } from "./starting_guard";

export const API_PREFIX = "/api/v0";

/** The Vite dev server the Console is proxied to in development. */
const DEV_CONSOLE_ORIGIN = "http://localhost:5173";

export interface MainAppOptions {
   controllers: AppServices;
   /** What this process is; a `build` process answers only the routes a host drives. */
   role: SettingValue<"role">;
   /** The `publisher.js` runtime data apps load. */
   dataAppRuntimePath: string;
   /**
    * Where the built Console lives, served with its SPA fallback. Absent in
    * development, where the Console is proxied to the Vite dev server instead,
    * and in tests, which serve no Console.
    */
   consoleRoot?: string;
   /** Proxy the Console to the Vite dev server (development only). */
   proxyConsoleToDevServer?: boolean;
   frameAncestors?: string;
   /** Requests per minute per client; 0 turns the limit off. */
   rateLimitPerMinute?: number;
   /** The Prometheus scrape handler, when the exporter is up. */
   metricsHandler?: express.RequestHandler;
   /**
    * The bearer tokens every request but the probes and CORS preflights must
    * carry (`GET /api/v0/status` without one answers only its state); empty
    * asks for none. Defaults to `auth.bearerTokens`.
    */
   bearerTokens?: readonly string[];
   /** The address its listener binds, which decides the Host check. Defaults to `host`. */
   bindHost?: string;
   /** Leave `/metrics` open while tokens are set. Defaults to `auth.metricsOpen`. */
   metricsOpen?: boolean;
}

export function createMainApp(options: MainAppOptions): express.Express {
   const { controllers } = options;
   const { environmentStore } = controllers;
   const app = express();
   app.use(loggerMiddleware);
   app.use(httpMetricsMiddleware);
   // Ahead of every early-answering middleware (the rate limiter's 429
   // included), so the frame-ancestors policy is on every response.
   app.use(frameAncestorsMiddleware(options.frameAncestors));
   // Ahead of every route and static file, the Console and /metrics included;
   // only the probes and CORS preflights pass without a token, and
   // GET /api/v0/status, reduced to its state, without any credential. A
   // pass-through when `auth.bearerTokens` is unset. Ahead of the rate limiter
   // too: a refusal costs less than counting it, and a token of 16 or more
   // characters is not found by guessing.
   const bearerTokens = options.bearerTokens ?? configuredBearerTokens();
   const hostGuard = loopbackHostGuard(
      options.bindHost ?? settings.get("host"),
      bearerTokens,
   );
   if (hostGuard) app.use(hostGuard);
   // With tokens set, CORS goes first too, so a 401 carries its headers and
   // the dev Console reads the 401, not an opaque CORS failure. Unset, the
   // order stays as it was.
   // A preflight continues to the check, which lets it through, and is
   // answered by the CORS middleware below as before.
   if (bearerTokens.length > 0) {
      app.use(
         cors({
            origin: DEV_CONSOLE_ORIGIN,
            credentials: true,
            preflightContinue: true,
         }),
      );
   }
   app.use(
      listenerAuthMiddleware(bearerTokens, {
         exemptStatus: true,
         exemptMetrics: options.metricsOpen ?? metricsOpen(),
      }),
   );
   // Before the build guard, which must judge the rewritten legacy request.
   app.use(legacyPackageNameMiddleware());
   // Ahead of the probes, so the one list of what a build process answers holds them too.
   if (options.role === "build") app.use(buildRoleGuard);
   // Health probes come before every middleware they do not need, such as
   // static-file serving, which would stat the filesystem first.
   registerHealthEndpoints(app, {
      loadProblems: () => environmentStore.getLoadProblems(),
      unrecoverable: () => environmentStore.getUnrecoverable(),
      bearerTokens,
   });
   // Mounted before every route; probes and /metrics are exempt inside it.
   app.use(rateLimitMiddleware(options.rateLimitPerMinute ?? 0));

   app.use("/environments", startingGuard);
   // Before the SPA catch-all and the dev-server proxy.
   registerDataAppStaticRoutes(
      app,
      environmentStore,
      options.dataAppRuntimePath,
   );
   if (options.consoleRoot) {
      app.use("/", express.static(options.consoleRoot));
      app.use(
         "/api-doc.html",
         express.static(path.join(options.consoleRoot, "api-doc.html")),
      );
   }
   if (options.proxyConsoleToDevServer) {
      app.use(
         createProxyMiddleware({
            target: DEV_CONSOLE_ORIGIN,
            changeOrigin: true,
            // A WebSocket upgrade never passes through Express middleware,
            // so with tokens set the dev proxy forwards none (Vite's hot
            // reload is then off).
            ws: bearerTokens.length === 0,
            pathFilter: (path) =>
               !path.startsWith("/api/") &&
               !path.startsWith("/metrics") &&
               !path.startsWith("/health"),
         }),
      );
   }
   app.use(cors({ origin: DEV_CONSOLE_ORIGIN, credentials: true }));

   // Compile takes a `files` overlay of up to MAX_OVERLAY_BYTES of text, which
   // JSON escaping can grow, so it parses a larger body; the overlay's own
   // bounds answer 413 past that. Parsed once: the general parser below skips
   // a body already read.
   const overlayBodyParser = bodyParser.json({
      limit: 2 * MAX_OVERLAY_BYTES + 1024 * 1024,
   });
   app.use(function overlayBody(req, res, next) {
      return isOverlayRoute(req.path)
         ? overlayBodyParser(req, res, next)
         : next();
   });
   app.use(bodyParser.json({ limit: "1mb" }));
   app.use(legacyPackageNameBodyMiddleware());

   if (options.metricsHandler) app.get("/metrics", options.metricsHandler);

   // After the health endpoints and /metrics, before every other route.
   app.use(drainingGuard);
   app.use(startingGuard);

   // After CORS, the body parser and the draining guard, so cross-origin SDK
   // consumers and authenticated requests both work.
   registerDataAppListRoute(app, API_PREFIX, environmentStore);
   registerApiRoutes(app, API_PREFIX, controllers);
   // Legacy `/projects/...` aliases; must precede the SPA catch-all.
   registerLegacyRoutes(app, controllers);
   if (options.consoleRoot) {
      registerSpaFallback(
         app,
         API_PREFIX,
         options.consoleRoot,
         environmentStore,
      );
   }
   app.use(unhandledErrorMiddleware);
   return app;
}
