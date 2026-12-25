// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The admin listener's app: the DuckLake catalogs in one configured catalog
 * database, as resources (admin-api-doc.yaml). It acts on catalogs and their
 * buckets, never on this server's environments, packages or connections. It
 * starts only when PUBLISHER_ADMIN_PORT is set, and is unauthenticated like the
 * main API, so it binds loopback unless told otherwise.
 */

import bodyParser from "body-parser";
import express from "express";
import { isCalendarDate } from "../calendar_date";
import {
   type LoadProblem,
   registerHealthEndpoints,
   type UnrecoverableProblem,
} from "../service/server_root/health";
import { frameAncestorsMiddleware } from "./frame_ancestors";
import {
   hostOriginGuard,
   isIpLiteralHost,
   isLoopbackHost,
   normalizeAllowedHost,
} from "./host_origin_guard";
import {
   configuredBearerTokens,
   listenerAuthMiddleware,
   metricsOpen,
} from "../listener_auth";
import { httpMetricsMiddleware } from "../http_metrics";
import { logger, loggerMiddleware } from "../logger";
import type { WatchModeController } from "../controller/watch-mode.controller";
import {
   type CatalogAdmin,
   CatalogAdminError,
} from "../service/admin/catalog_admin";
import { ISO_TIMESTAMP } from "../service/materialization/domain/extract_resolution";
import { markDeprecated } from "../deprecations/deprecation_notes";
import { BadRequestError } from "../errors";
import { parseIntegerParam, parseLimitParam } from "../query_param_utils";
import { redactSecrets, redactSecretsDeep } from "../redaction";
import {
   apiRoute,
   logRefusal,
   sendRouteError,
   unhandledErrorMiddleware,
} from "./json_route";

const ADMIN_API_PREFIX = "/api/v0";

/** An admin refusal answers its own status with `{code, message, reason}`, logged once. */
function sendAdminRefusal(
   req: express.Request,
   res: express.Response,
   error: CatalogAdminError,
): void {
   logRefusal(req, error)(error.status);
   if (error.headers) res.set(error.headers);
   res.status(error.status).json({
      code: error.status,
      message: redactSecrets(error.message, "operator"),
      reason: error.reason,
      ...(error.detail
         ? { detail: redactSecretsDeep(error.detail, "operator") }
         : {}),
   });
}

const invalidRequest = (message: string) =>
   new CatalogAdminError(400, "INVALID_REQUEST", message);

function refuseQueryParameters(req: express.Request, instead = ""): void {
   if (Object.keys(req.query).length > 0) {
      throw invalidRequest(`The request takes no query parameters.${instead}`);
   }
}

const MAX_SNAPSHOT_IDS = 1000;

const ZONE_SUFFIX = /(?:Z|[+-]\d{2}:?\d{2})$/i;

/** `shape`, when given, is the POST's: it also refuses a day or hour `Date` would roll into the next. */
function snapshotCutoff(raw: unknown, shape?: RegExp): Date {
   const at =
      typeof raw === "string" &&
      (!shape ||
         (shape.test(raw) &&
            isCalendarDate(raw.slice(0, 10)) &&
            raw.slice(11, 13) !== "24"))
         ? new Date(raw)
         : null;
   // Past year 9999 in UTC, `toISOString` writes a form DuckDB cannot read.
   if (!at || Number.isNaN(at.getTime()) || at.toISOString().startsWith("+")) {
      if (shape && typeof raw === "string" && ZONE_SUFFIX.test(raw)) {
         throw invalidRequest(
            "'olderThan' must be a real ISO 8601 date-time, written like " +
               `2026-01-31T00:00:00Z; got ${JSON.stringify(raw)}.`,
         );
      }
      throw invalidRequest(
         "'olderThan' is required: an ISO 8601 date-time" +
            (shape ? " with a zone." : "."),
      );
   }
   return at;
}

/** What a snapshot expiration selects: a cutoff, or a list of ids. */
function snapshotSelection(
   body: Record<string, unknown>,
): Date | { snapshotIds: number[] } {
   const { olderThan, snapshotIds: ids, ...rest } = body;
   if (
      Object.keys(rest).length > 0 ||
      (olderThan === undefined) === (ids === undefined)
   ) {
      throw invalidRequest(
         "The body takes exactly one of 'olderThan' and 'snapshotIds'.",
      );
   }
   if (olderThan !== undefined) {
      return snapshotCutoff(olderThan, ISO_TIMESTAMP);
   }
   if (
      !Array.isArray(ids) ||
      ids.length === 0 ||
      ids.length > MAX_SNAPSHOT_IDS ||
      !ids.every((id) => Number.isSafeInteger(id) && id >= 0)
   ) {
      throw invalidRequest(
         `'snapshotIds' is 1 to ${MAX_SNAPSHOT_IDS} snapshot ids, integers from 0 to 2^53 - 1.`,
      );
   }
   return { snapshotIds: [...new Set<number>(ids)] };
}

/**
 * A JSON route: the handler's value is the body with `status`; an admin refusal
 * answers its own status with `{code, message, reason}`; anything else maps as
 * every other route's error does.
 */
function adminRoute(
   catalogs: CatalogAdmin | null,
   handler: (
      catalogs: CatalogAdmin,
      req: express.Request,
      res: express.Response,
   ) => Promise<unknown>,
   { status = 200 }: { status?: number } = {},
): express.RequestHandler {
   return async (req, res) => {
      try {
         if (!catalogs) {
            throw new CatalogAdminError(
               503,
               "CATALOG_DATABASE_NOT_CONFIGURED",
               "No catalog database is configured: set PUBLISHER_ADMIN_CATALOG_DATABASE.",
            );
         }
         const result = await handler(catalogs, req, res);
         if (!res.headersSent) res.status(status).json(result);
      } catch (error) {
         if (error instanceof CatalogAdminError) {
            sendAdminRefusal(req, res, error);
            return;
         }
         sendRouteError(res, error as Error, logRefusal(req, error as Error));
      }
   };
}

/** A list's page size: `limit`, an integer from 1 to 1000, default 100. */
function listLimit(req: express.Request): number {
   const raw = req.query.limit;
   const parsed = parseLimitParam(raw);
   if (!parsed.ok || (parsed.value ?? 100) > 1000) {
      throw new CatalogAdminError(
         400,
         "INVALID_REQUEST",
         `'limit' must be an integer from 1 to 1000, in base-10 digits; got ${JSON.stringify(raw)}.`,
      );
   }
   return parsed.value ?? 100;
}

/** The snapshot list's `before`: one snapshot id, or none. */
function listBefore(req: express.Request): number | undefined {
   const raw = req.query.before;
   const parsed = parseIntegerParam(raw);
   if (!parsed.ok) {
      throw invalidRequest(
         `'before' must be one snapshot id, in base-10 digits; got ${JSON.stringify(raw)}.`,
      );
   }
   return parsed.value;
}

/** A list's `after`: one cursor, or none. */
function listAfter(req: express.Request): string | undefined {
   const raw = req.query.after;
   if (raw !== undefined && typeof raw !== "string") {
      throw new CatalogAdminError(
         400,
         "INVALID_REQUEST",
         "'after' must be given once, as the `nextCursor` of the page before.",
      );
   }
   return raw;
}

function registerAdminRoutes(
   app: express.Express,
   apiPrefix: string,
   catalogs: CatalogAdmin | null,
): void {
   const catalog = `${apiPrefix}/catalogs/:catalogName`;
   const schema = `${catalog}/schemas/:schemaName`;
   const table = `${schema}/tables/:tableName`;

   app.get(
      `${apiPrefix}/catalogs`,
      adminRoute(catalogs, (c) => c.listCatalogs()),
   );
   app.post(
      `${apiPrefix}/catalogs`,
      adminRoute(catalogs, (c, req) => c.createCatalog(req.body ?? {}), {
         status: 201,
      }),
   );
   app.get(
      catalog,
      adminRoute(catalogs, (c, req) => c.getCatalog(req.params.catalogName)),
   );
   app.patch(
      catalog,
      adminRoute(catalogs, (c, req) =>
         c.updateCatalog(req.params.catalogName, req.body ?? {}),
      ),
   );
   app.put(
      schema,
      adminRoute(catalogs, async (c, req, res) => {
         const { schema: result, created } = await c.createSchema(
            req.params.catalogName,
            req.params.schemaName,
            req.body,
            req.get("If-None-Match") === "*",
         );
         res.status(created ? 201 : 200).json(result);
      }),
   );
   app.delete(
      schema,
      adminRoute(catalogs, async (c, req, res) => {
         await c.deleteSchema(req.params.catalogName, req.params.schemaName);
         res.status(204).send();
      }),
   );
   app.get(
      `${catalog}/tables`,
      adminRoute(catalogs, (c, req) => c.listTables(req.params.catalogName)),
   );
   app.get(
      `${schema}/tables`,
      adminRoute(catalogs, (c, req) =>
         c.listTables(req.params.catalogName, req.params.schemaName),
      ),
   );
   app.get(
      table,
      adminRoute(catalogs, (c, req) =>
         c.getTable(
            req.params.catalogName,
            req.params.schemaName,
            req.params.tableName,
         ),
      ),
   );
   app.put(
      table,
      adminRoute(catalogs, async (c, req, res) => {
         const { table: result, created } = await c.putTable(
            req.params.catalogName,
            req.params.schemaName,
            req.params.tableName,
            req.body ?? {},
            req.get("If-None-Match") === "*",
            req.get("Idempotency-Key"),
         );
         res.status(created ? 201 : 200).json(result);
      }),
   );
   app.post(
      `${table}/loads`,
      adminRoute(catalogs, async (c, req, res) => {
         const { load, created } = await c.loadTable(
            req.params.catalogName,
            req.params.schemaName,
            req.params.tableName,
            req.body,
            req.get("Idempotency-Key"),
         );
         // Relative, so a gateway that rewrites the path keeps it; a trailing slash moves the base it resolves against.
         if (created) {
            res.location(`${req.path.endsWith("/") ? "" : "loads/"}${load.id}`);
         }
         res.status(created ? 201 : 200).json(load);
      }),
   );
   app.get(
      `${table}/loads`,
      adminRoute(catalogs, (c, req) =>
         c.listLoads(
            req.params.catalogName,
            req.params.schemaName,
            req.params.tableName,
            listLimit(req),
            listAfter(req),
         ),
      ),
   );
   app.get(
      `${table}/loads/:loadId`,
      adminRoute(catalogs, (c, req) =>
         c.getLoad(
            req.params.catalogName,
            req.params.schemaName,
            req.params.tableName,
            req.params.loadId,
         ),
      ),
   );
   app.post(
      `${table}/compactions`,
      adminRoute(catalogs, (c, req) => {
         refuseQueryParameters(req);
         return c.compactTable(
            req.params.catalogName,
            req.params.schemaName,
            req.params.tableName,
            req.body,
         );
      }),
   );
   app.delete(
      table,
      adminRoute(catalogs, async (c, req, res) => {
         await c.deleteTable(
            req.params.catalogName,
            req.params.schemaName,
            req.params.tableName,
         );
         res.status(204).send();
      }),
   );
   app.get(
      `${catalog}/snapshots`,
      adminRoute(catalogs, (c, req) =>
         c.listSnapshots(
            req.params.catalogName,
            listLimit(req),
            listBefore(req),
         ),
      ),
   );
   // The expiration below by cutoff only: register entry catalog-snapshots-delete.
   app.delete(
      `${catalog}/snapshots`,
      markDeprecated("catalog_snapshots_delete"),
      adminRoute(catalogs, async (c, req) => {
         const done = await c.deleteSnapshots(
            req.params.catalogName,
            snapshotCutoff(req.query.olderThan),
         );
         // Its released callers read only the counts, so a 200 would pass for success.
         if (done.fileCleanupError) {
            throw new CatalogAdminError(
               500,
               "FILE_CLEANUP_FAILED",
               done.fileCleanupError.message,
            );
         }
         return done;
      }),
   );
   app.post(
      `${catalog}/snapshot-expirations`,
      adminRoute(catalogs, async (c, req) => {
         refuseQueryParameters(
            req,
            " Send 'olderThan' or 'snapshotIds' in the JSON body.",
         );
         return c.deleteSnapshots(
            req.params.catalogName,
            snapshotSelection(req.body ?? {}),
         );
      }),
   );
}

/**
 * Watch mode, one resource: what this process watches for local development.
 * GET reads it, PUT sets the watched environment (turning it on, or moving it),
 * DELETE turns it off. The live-reload event stream a dashboard listens to stays
 * on the main API.
 */
function registerWatchModeRoutes(
   app: express.Express,
   apiPrefix: string,
   watchMode: WatchModeController,
): void {
   const path = `${apiPrefix}/watch-mode`;
   app.get(
      path,
      apiRoute(async () => watchMode.current()),
   );
   app.put(
      path,
      apiRoute(async (req) => {
         const environmentName = req.body?.environmentName;
         if (typeof environmentName !== "string" || !environmentName) {
            throw new BadRequestError("'environmentName' is required.");
         }
         return watchMode.watch(environmentName);
      }),
   );
   app.delete(
      path,
      apiRoute(async (_req, res) => {
         await watchMode.unwatch();
         res.status(204).send();
      }),
   );
}

const ALLOWED_HOSTS_SETTING = "admin.allowedHosts";

const PROBE_PATH = /^\/(health|metrics)(\/|$)/i;

/** The allowed hosts, normalized: a bad entry fails startup here, before anything opens, and a listener off loopback with none listed warns once. */
export function resolveAdminAllowedHosts(
   bindHost: string,
   allowedHosts: readonly string[],
): readonly string[] {
   const hosts = allowedHosts.map((entry) =>
      normalizeAllowedHost(entry, ALLOWED_HOSTS_SETTING),
   );
   if (!isLoopbackHost(bindHost) && hosts.length === 0) {
      logger.warn(
         `The admin API binds ${bindHost} but admin.allowedHosts is empty, so it answers only loopback Host names. Set PUBLISHER_ADMIN_ALLOWED_HOSTS to the names its clients reach it by.`,
      );
   }
   return hosts;
}

/**
 * The admin app; `catalogs` is null when no catalog database is configured, and
 * `watchMode` is null with `role: admin`, which loads no environments to watch.
 * `metrics` serves `/metrics` when the admin listener is the process's only
 * one; in-process, the main API already serves the same registry.
 * `loadProblems` is what strict readiness fails on, and `unrecoverable` what
 * strict liveness fails on; the standalone admin server loads no packages and
 * passes neither. `allowedHosts` are the Host names beyond loopback it
 * answers, as {@link resolveAdminAllowedHosts} returns them.
 */
export function createAdminApp(
   catalogs: CatalogAdmin | null,
   watchMode: WatchModeController | null,
   {
      metrics,
      loadProblems,
      unrecoverable,
      allowedHosts = [],
      bearerTokens = configuredBearerTokens(),
   }: {
      metrics?: express.RequestHandler;
      loadProblems?: () => readonly LoadProblem[];
      unrecoverable?: () => readonly UnrecoverableProblem[];
      allowedHosts?: readonly string[];
      /** Defaults to `auth.bearerTokens`; empty asks for none. */
      bearerTokens?: readonly string[];
   } = {},
): express.Express {
   const adminApp = express();
   adminApp.use(frameAncestorsMiddleware("'none'"));
   const guard = hostOriginGuard(allowedHosts, (req, res, reason, message) =>
      sendAdminRefusal(
         req,
         res,
         new CatalogAdminError(
            403,
            reason,
            reason === "HOST_NOT_ALLOWED"
               ? `${message} Name it in ${ALLOWED_HOSTS_SETTING} (PUBLISHER_ADMIN_ALLOWED_HOSTS).`
               : message,
         ),
      ),
   );
   // A probe or scrape by pod IP answers without browser headers; any other Host gets the full checks, since a rebinding page over plain http sends no Origin or Sec-Fetch-* on a same-origin GET.
   // Not mounted on the paths: a mounted `req.path` is relative, and a refusal logs it. Matched as Express routes: any case, whole segments.
   adminApp.use((req, res, next) =>
      PROBE_PATH.test(req.path) &&
      (req.headers.origin !== undefined ||
         req.headers["sec-fetch-site"] !== undefined ||
         !isIpLiteralHost(req.headers.host))
         ? guard(req, res, next)
         : next(),
   );
   registerHealthEndpoints(adminApp, {
      loadProblems,
      unrecoverable,
      bearerTokens,
   });
   // Before /metrics and every route, after the probes. Unlike the main app,
   // /metrics sits ahead of the logger here, so the guard logs its own 401s.
   adminApp.use(
      listenerAuthMiddleware(bearerTokens, {
         exemptPreflight: false,
         exemptMetrics: metricsOpen(),
         logRefusals: true,
      }),
   );
   if (metrics) adminApp.get("/metrics", metrics);
   adminApp.use(loggerMiddleware);
   adminApp.use(httpMetricsMiddleware);
   adminApp.use(guard);
   adminApp.use(bodyParser.json({ limit: "1mb" }));
   registerAdminRoutes(adminApp, ADMIN_API_PREFIX, catalogs);
   if (watchMode)
      registerWatchModeRoutes(adminApp, ADMIN_API_PREFIX, watchMode);
   adminApp.use(unhandledErrorMiddleware);
   return adminApp;
}
