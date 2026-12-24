// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/* eslint-disable @typescript-eslint/no-explicit-any */
/**
 * Legacy `/projects/...` aliases of the `/environments/...` API, kept for SDK
 * clients that predate the rename (e.g. `@malloydata/db-publisher`). Removable
 * once those clients have migrated.
 *
 * - Reuses the controllers `main_server.ts` wires up; only the URL surface
 *   differs. The routes that declared `versionId` read it as the
 *   `/environments` routes do: omitted means `latest`.
 * - Most payloads are wire-identical between the two specs; materialization
 *   responses are remapped `environmentId` -> `projectId`.
 * - Watch-mode is not exposed here. `/status` is shared, so legacy clients get
 *   the `environments`-keyed payload.
 */

import { recordDeprecatedUsage } from "../deprecations/deprecated_usage_metrics";
import {
   loadLabelOf,
   withRequestLoadDeadline,
} from "../service/sessions/package_load_deadline";
import { requestTimeoutMs } from "../service/query/query_request_timeout";
import { TABLE_INCLUDES } from "../controller/connection.controller";
import type { Express, Request } from "express";
import { CompileController } from "../controller/compile.controller";
import { ConnectionController } from "../controller/connection.controller";
import { DatabaseController } from "../controller/database.controller";
import { MaterializationController } from "../controller/materialization.controller";
import { ModelController } from "../controller/model.controller";
import {
   loadFindingsAnswer,
   PackageController,
   setPackagePatchDeprecationHeaders,
} from "../controller/package.controller";
import { QueryController } from "../controller/query.controller";
import { BadRequestError } from "../errors";
import { logger, redactSensitive } from "../logger";
import { accessIdentityOf } from "../service/governance/access_record";
import { apiRoute, disconnectSignal, wildcardParam } from "./json_route";
import type { QuerySlots } from "../service/query/query_concurrency";
import { normalizeQueryArray } from "../query_param_utils";
import {
   includeParam,
   assertListingTakesNoVersionId,
   booleanParam,
   queryVersionRefOf,
   assertNoCollectionReload,
   assertNoDryRun,
   assertNoEnvironmentReload,
   assertNoDropTables,
   limitParam,
   offsetParam,
   optionalBooleanParam,
   versionRefOf,
} from "./route_params";
import { processStorageDestinationsOrThrow } from "../service/connections/connection_config";
import type { EnvironmentAdmin } from "../service/server_root/environment_ports";
import { parseEnvironmentName } from "../service/core/identity";
import { requestContractLocation } from "../service/inputs/contract_location";

const LEGACY_API_PREFIX = "/api/v0";

/** Bag of controllers shared with the new server. */
export interface LegacyControllerSet {
   environmentStore: EnvironmentAdmin;
   connectionController: ConnectionController;
   modelController: ModelController;
   packageController: PackageController;
   databaseController: DatabaseController;
   queryController: QueryController;
   compileController: CompileController;
   materializationController: MaterializationController;
   /** The process's one query-slot pool, shared with the new routes. */
   querySlots: QuerySlots;
}

// ─── response/body field mappers ───────────────────────────────────────────

function remapMaterializationResponse(mat: any): any {
   if (!mat || typeof mat !== "object") return mat;
   if (Array.isArray(mat)) {
      return mat.map(remapMaterializationResponse);
   }
   const out: Record<string, any> = { ...mat };
   if ("environmentId" in out) {
      out.projectId = out.environmentId;
      delete out.environmentId;
   }
   return out;
}

// ─── route registration ────────────────────────────────────────────────────

export function registerLegacyRoutes(
   app: Express,
   controllers: LegacyControllerSet,
) {
   const {
      environmentStore,
      connectionController,
      modelController,
      packageController,
      databaseController,
      queryController,
      compileController,
      materializationController,
      querySlots,
   } = controllers;
   // Every request under /projects counts.
   // deprecation:projects-routes
   app.use(
      `${LEGACY_API_PREFIX}/projects`,
      function countLegacyProjectsRoute(_req, _res, next) {
         recordDeprecatedUsage("projects_routes");
         next();
      },
   );
   // ── projects (== environments) ──────────────────────────────────────────
   app.get(
      `${LEGACY_API_PREFIX}/projects`,
      apiRoute(async (req) => {
         assertNoCollectionReload(
            req,
            `${LEGACY_API_PREFIX}/projects/{projectName}/packages/{packageName}`,
         );
         return environmentStore.listEnvironments();
      }),
   );

   app.post(
      `${LEGACY_API_PREFIX}/projects`,
      apiRoute(async (req) => {
         assertNoDryRun(req);
         // Redacted for the same reason as the `POST /environments` twin: the
         // body can carry connection and storage-destination configs.
         logger.info("Adding project", { body: redactSensitive(req.body) });
         // Gated like its twin. An alias is still a create, so a destination the
         // server cannot read must not come back as a 200 that quietly omits it.
         processStorageDestinationsOrThrow(req.body?.storageDestinations ?? []);
         const environment = await environmentStore.addEnvironment(req.body);
         return environmentStore.serializeEnvironment(environment);
      }),
   );

   app.get(
      `${LEGACY_API_PREFIX}/projects/:projectName`,
      apiRoute(async (req) => {
         // As its twin, /environments/{environmentName}: the reload was
         // removed in 0.27.0, and is refused rather than read as a plain read.
         assertNoEnvironmentReload(req);
         const environment = await environmentStore.getEnvironment(
            parseEnvironmentName(req.params.projectName),
         );
         return environmentStore.serializeEnvironment(environment);
      }),
   );

   app.patch(
      `${LEGACY_API_PREFIX}/projects/:projectName`,
      apiRoute(async (req) => {
         assertNoDryRun(req);
         // As /api/v0: only the environment the URL names.
         const environment = await environmentStore.updateEnvironment(
            req.params.projectName,
            req.body ?? {},
         );
         return environmentStore.serializeEnvironment(environment);
      }),
   );

   app.delete(
      `${LEGACY_API_PREFIX}/projects/:projectName`,
      apiRoute(async (req) => {
         assertNoDryRun(req);
         const environment = await environmentStore.deleteEnvironment(
            req.params.projectName,
         );
         return environment?.serialize();
      }),
   );

   // ── connections ─────────────────────────────────────────────────────────
   const conn = `${LEGACY_API_PREFIX}/projects/:projectName/connections/:connectionName`;
   const pkgConn = `${LEGACY_API_PREFIX}/projects/:projectName/packages/:packageName/connections/:connectionName`;

   app.get(
      `${LEGACY_API_PREFIX}/projects/:projectName/connections`,
      apiRoute((req) =>
         connectionController.listConnections(req.params.projectName),
      ),
   );
   // A proxy's extract describe, which db-publisher's connectionUri (the
   // `/projects` form) reaches here.
   app.post(
      `${conn}/extractDescribe`,
      querySlots.middleware,
      querySlots.guard(
         apiRoute((req) =>
            connectionController.describeExtract(
               req.params.projectName,
               req.params.connectionName,
               req.body,
            ),
         ),
      ),
   );
   app.get(
      conn,
      apiRoute((req) =>
         connectionController.getConnection(
            req.params.projectName,
            req.params.connectionName,
         ),
      ),
   );
   app.post(
      conn,
      apiRoute(
         (req) =>
            connectionController.addConnection(
               req.params.projectName,
               req.params.connectionName,
               req.body,
            ),
         { status: 201 },
      ),
   );
   app.patch(
      conn,
      apiRoute((req) =>
         connectionController.updateConnection(
            req.params.projectName,
            req.params.connectionName,
            req.body,
         ),
      ),
   );
   app.delete(
      conn,
      apiRoute((req) =>
         connectionController.deleteConnection(
            req.params.projectName,
            req.params.connectionName,
         ),
      ),
   );
   // /connections/test has no project segment and is served by the main app.

   // Each route project-wide and per package (the package's duckdb context).
   // Unlike the modern routes these read no versionId. The SQL routes run live
   // database work, so they are admission-controlled like a query; timeouts
   // and row/byte caps are enforced by the shared controllers.
   for (const [prefix, scoped] of [
      [conn, false],
      [pkgConn, true],
   ] as const) {
      const packageName = (req: Request) =>
         scoped ? req.params.packageName : undefined;
      app.get(
         `${prefix}/schemas`,
         apiRoute((req) =>
            connectionController.listSchemas(
               req.params.projectName,
               req.params.connectionName,
               packageName(req),
            ),
         ),
      );
      app.get(
         `${prefix}/schemas/:schemaName/tables`,
         apiRoute((req) =>
            connectionController.listTables(
               req.params.projectName,
               req.params.connectionName,
               req.params.schemaName,
               normalizeQueryArray(req.query.tableNames),
               packageName(req),
            ),
         ),
      );
      app.get(
         `${prefix}/schemas/:schemaName/tables/:tablePath`,
         apiRoute((req) =>
            connectionController.getTable(
               req.params.projectName,
               req.params.connectionName,
               req.params.schemaName,
               req.params.tablePath,
               packageName(req),
               undefined,
               { include: includeParam(req, TABLE_INCLUDES) },
            ),
         ),
      );
      // The stats route, on the path a `publisher` proxy connection
      // whose connectionUri is a `/projects/...` one forwards to.
      app.get(
         `${prefix}/schemas/:schemaName/tables/:tablePath/stats`,
         apiRoute((req, res) =>
            connectionController.getTableStats(
               req.params.projectName,
               req.params.connectionName,
               req.params.schemaName,
               req.params.tablePath,
               packageName(req),
               undefined,
               {
                  identity: accessIdentityOf(req.headers),
                  signal: disconnectSignal(res),
                  // Held for the read, from the shared pool.
                  admit: () =>
                     querySlots.tryAcquire(req.route?.path ?? req.path),
               },
            ),
         ),
      );
      app.post(
         `${prefix}/sqlSource`,
         querySlots.middleware,
         querySlots.guard(
            apiRoute((req, res) =>
               connectionController.getConnectionSqlSource(
                  req.params.projectName,
                  req.params.connectionName,
                  req.body.sqlStatement as string,
                  packageName(req),
                  undefined,
                  disconnectSignal(res),
               ),
            ),
         ),
      );
      // queryData (GET) was removed from the modern surface.
      app.get(
         `${prefix}/queryData`,
         querySlots.middleware,
         querySlots.guard(
            apiRoute((req, res) =>
               connectionController.getConnectionQueryData(
                  req.params.projectName,
                  req.params.connectionName,
                  req.query.sqlStatement as string,
                  req.query.options as string,
                  packageName(req),
                  undefined,
                  undefined,
                  accessIdentityOf(req.headers),
                  disconnectSignal(res),
               ),
            ),
         ),
      );
      app.post(
         `${prefix}/sqlQuery`,
         querySlots.middleware,
         querySlots.guard(
            apiRoute((req, res) =>
               connectionController.getConnectionQueryData(
                  req.params.projectName,
                  req.params.connectionName,
                  req.body.sqlStatement as string,
                  (req.body?.options || req.query.options) as string,
                  packageName(req),
                  undefined,
                  undefined,
                  accessIdentityOf(req.headers),
                  disconnectSignal(res),
               ),
            ),
         ),
      );
      app.post(
         `${prefix}/sqlTemporaryTable`,
         querySlots.middleware,
         querySlots.guard(
            apiRoute((req, res) =>
               connectionController.getConnectionTemporaryTable(
                  req.params.projectName,
                  req.params.connectionName,
                  req.body.sqlStatement as string,
                  packageName(req),
                  undefined,
                  accessIdentityOf(req.headers),
                  disconnectSignal(res),
               ),
            ),
         ),
      );
   }

   // ── packages ────────────────────────────────────────────────────────────
   app.get(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages`,
      apiRoute(async (req) => {
         assertListingTakesNoVersionId(req.query.versionId);
         assertNoCollectionReload(
            req,
            `${LEGACY_API_PREFIX}/projects/${req.params.projectName}/packages/{packageName}`,
         );
         return packageController.listPackages(req.params.projectName);
      }),
   );

   app.post(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages`,
      apiRoute(
         async (req, _res, disconnect) => {
            assertNoDryRun(req);
            // The same deadline and cancel as /environments' publish.
            const _package = await withRequestLoadDeadline(
               loadLabelOf(req.body?.name),
               disconnect,
               () =>
                  packageController.addPackage(
                     req.params.projectName,
                     req.body,
                     optionalBooleanParam(req, "strict"),
                  ),
            );
            // As the /environments route: a publish also answers what the
            // version reads and the contract it captured (docs/inputs.md, §2),
            // and what its load refused (§4, §5).
            return _package
               ? {
                    ..._package.getPackageMetadata(),
                    ..._package.inputsAnswer(),
                    ...loadFindingsAnswer(_package),
                 }
               : undefined;
         },
         { cancelOnDisconnect: true },
      ),
   );

   app.get(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages/:packageName`,
      apiRoute(
         async (req, _res, disconnect) => {
            const startedAt = performance.now();
            const reload = booleanParam(req, "reload");
            // As the /environments route: a reload's input-contract requests
            // (docs/inputs.md, §2), passed only when asked for.
            const strict = booleanParam(req, "strict");
            const contractLocation = requestContractLocation(
               req.query.contractLocation,
            );
            const get = () =>
               strict || contractLocation
                  ? packageController.getPackage(
                       req.params.projectName,
                       req.params.packageName,
                       reload,
                       versionRefOf(req),
                       { strict, contractLocation },
                    )
                  : packageController.getPackage(
                       req.params.projectName,
                       req.params.packageName,
                       reload,
                       versionRefOf(req),
                    );
            // The same deadline and cancel as /environments' reload.
            return reload
               ? withRequestLoadDeadline(
                    req.params.packageName,
                    disconnect,
                    get,
                    startedAt,
                 )
               : get();
         },
         { cancelOnDisconnect: true },
      ),
   );

   app.patch(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages/:packageName`,
      apiRoute(async (req, res) => {
         setPackagePatchDeprecationHeaders(res);
         assertNoDryRun(req);
         return packageController.updatePackage(
            req.params.projectName,
            req.params.packageName,
            req.body,
         );
      }),
   );

   app.delete(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages/:packageName`,
      apiRoute(async (req) => {
         assertNoDryRun(req);
         return packageController.deletePackage(
            req.params.projectName,
            req.params.packageName,
         );
      }),
   );

   // ── models ──────────────────────────────────────────────────────────────
   app.get(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages/:packageName/models`,
      apiRoute(async (req) => {
         return modelController.listModels(
            req.params.projectName,
            req.params.packageName,
            { versionId: versionRefOf(req) },
         );
      }),
   );

   app.get(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages/:packageName/models/*?`,
      apiRoute(async (req) => {
         const modelPath = wildcardParam(req);
         return modelController.getModel(
            req.params.projectName,
            req.params.packageName,
            modelPath,
            { versionId: versionRefOf(req) },
         );
      }),
   );

   // Accepts no authorize bypass, deliberately: it passes no `givens` either,
   // and every route that can disable a gate is one more to audit. Pinned by
   // authorize_bypass_wiring. Its query slot is taken once the model
   // resolves, as on the environments route.
   app.post(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages/:packageName/models/*?/query`,
      apiRoute(async (req) => {
         // The query's own timeout, read and capped as the environments
         // route does (a 400 over query.maxTimeoutMs).
         let timeoutMs: number | undefined;
         try {
            timeoutMs = requestTimeoutMs(req.body?.timeoutMs);
         } catch (error) {
            // Refused before the query starts: it still writes its access
            // record (docs/access-record.md), as the environments route does.
            await queryController.recordRefusal(
               req.params.projectName,
               req.params.packageName,
               wildcardParam(req),
               req.body ?? {},
               accessIdentityOf(req.headers),
               error as Error,
            );
            throw error;
         }
         return queryController.getQuery(
            {
               environmentName: req.params.projectName,
               packageName: req.params.packageName,
               modelPath: wildcardParam(req),
               sourceName: req.body.sourceName,
               queryName: req.body.queryName,
               query: req.body.query,
               compactJson: req.body.compactJson === true,
               filterParams: req.body.filterParams ?? req.body.sourceFilters,
               bypassFilters:
                  req.body.bypassFilters === true ? true : undefined,
               versionId: queryVersionRefOf(req),
               identity: accessIdentityOf(req.headers),
               ...(timeoutMs !== undefined ? { timeoutMs } : {}),
            },
            { querySlotLabel: req.route?.path ?? req.path },
         );
      }),
   );

   app.post(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages/:packageName/models/:modelName/compile`,
      // Gated like the modern compile route.
      querySlots.middleware,
      querySlots.guard(
         apiRoute(async (req) => {
            return compileController.compile(
               req.params.projectName,
               req.params.packageName,
               req.params.modelName,
               req.body.source,
               req.body.includeSql === true,
            );
         }),
      ),
   );

   // ── databases ───────────────────────────────────────────────────────────
   app.get(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages/:packageName/databases`,
      apiRoute(async (req) => {
         return databaseController.listDatabases(
            req.params.projectName,
            req.params.packageName,
            versionRefOf(req),
         );
      }),
   );

   // ── materializations ────────────────────────────────────────────────────
   app.post(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages/:packageName/materializations`,
      apiRoute(
         async (req) => {
            const build = await materializationController.createMaterialization(
               req.params.projectName,
               req.params.packageName,
               req.body || {},
            );
            return remapMaterializationResponse(build);
         },
         { status: 201 },
      ),
   );

   app.get(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages/:packageName/materializations`,
      apiRoute(async (req) => {
         const limit = limitParam(req);
         const offset = offsetParam(req);
         const builds = await materializationController.listMaterializations(
            req.params.projectName,
            req.params.packageName,
            { limit, offset },
         );
         return remapMaterializationResponse(builds);
      }),
   );

   app.get(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages/:packageName/materializations/:materializationId`,
      apiRoute(async (req) => {
         const build = await materializationController.getMaterialization(
            req.params.projectName,
            req.params.packageName,
            req.params.materializationId,
         );
         return remapMaterializationResponse(build);
      }),
   );

   app.post(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages/:packageName/materializations/:materializationId`,
      apiRoute(async (req) => {
         const action = req.query.action;
         if (action !== "stop") {
            throw new BadRequestError(
               `Unsupported action '${String(action ?? "")}'. Expected 'stop'.`,
            );
         }
         return remapMaterializationResponse(
            await materializationController.stopMaterialization(
               req.params.projectName,
               req.params.packageName,
               req.params.materializationId,
            ),
         );
      }),
   );

   app.delete(
      `${LEGACY_API_PREFIX}/projects/:projectName/packages/:packageName/materializations/:materializationId`,
      apiRoute(async (req, res) => {
         assertNoDropTables(req);
         await materializationController.deleteMaterialization(
            req.params.projectName,
            req.params.packageName,
            req.params.materializationId,
         );
         res.status(204).send();
      }),
   );

   logger.info(
      "Legacy /projects/* routes registered for backwards compatibility",
   );
}
