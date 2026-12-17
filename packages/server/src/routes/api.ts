// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `/api/v0` route table. Every JSON route goes through {@link apiRoute},
 * which maps a thrown error to its status and logs it once:
 * a 4xx at `warn`, a 5xx at `error`. Registration order matters where paths
 * overlap (the `models/*?` routes), so keep it.
 */

import { requestContractLocation } from "../service/inputs/contract_location";
import {
   loadLabelOf,
   withRequestLoadDeadline,
} from "../service/package_load_deadline";
import { TABLE_INCLUDES } from "../controller/connection.controller";
import {
   MODEL_READ_INCLUDES,
   type ModelReadInclude,
} from "../controller/model.controller";
import { deprecatedResponse, markDeprecated } from "../deprecations/notes";
import {
   liveReloadEventData,
   type WatchedChange,
} from "../controller/watch-mode.controller";
import type { GivenValue } from "@malloydata/malloy";
import type express from "express";
import { readBypassAuthorize } from "../authorize_bypass_header";
import type { AppServices } from "../app_services";
import { accessIdentityOf } from "../service/access_record";
import { setPackagePatchDeprecationHeaders } from "../controller/package.controller";
import {
   AdmissionRefusedError,
   BadRequestError,
   ServiceUnavailableError,
} from "../errors";
import { setFilterDeprecationHeaders } from "../filter_deprecation";
import { logger, redactSensitive } from "../logger";
import { normalizeQueryArray } from "../query_param_utils";
import { timeReportRead } from "../report_metrics";
import {
   includeParam,
   assertListingTakesNoVersionId,
   booleanParam,
   optionalBooleanParam,
   includeHiddenParam,
   createBodyWithVersionId,
   queryVersionRefOf,
   assertNoCollectionReload,
   assertNoDropTables,
   limitParam,
   offsetParam,
   versionRefOf,
} from "../route_params";
import { processStorageDestinationsOrThrow } from "../service/connection_config";
import { refuseListedDestinationSchema } from "../service/destination_overlap";
import {
   apiRoute,
   disconnectSignal,
   legacyErrorBody,
   logRefusal,
   recordGateRefusal,
   sendRouteError,
   wildcardParam,
} from "./json_route";
import { registerStorageDestinationRoutes } from "./storage_destinations";
import { reportWriteRoute } from "./report_write";
import { registerVersionRoutes } from "./versions";
import {
   parseEnvironmentName,
   parsePackageRef,
   VersionRef,
} from "../service/identity";
import { requestTimeoutMs } from "../query_request_timeout";
import { isRestIncludeHiddenFilesAndSources } from "../config";
import { assertTestSeam } from "../test_seam";

// Caps long-lived SSE streams so they cannot exhaust sockets or memory.
// Generous: legitimate use is one stream per open dashboard tab.
const MAX_SSE_CONNECTIONS = 1000;
let maxSseConnections = MAX_SSE_CONNECTIONS;

/** Lower the live-reload stream cap, so a spec can reach it; undefined restores it. */
export function setMaxSseConnectionsForTests(max: number | undefined): void {
   assertTestSeam("setMaxSseConnectionsForTests");
   maxSseConnections = max ?? MAX_SSE_CONNECTIONS;
}

export function registerApiRoutes(
   app: express.Express,
   apiPrefix: string,
   c: AppServices,
): void {
   const env = `${apiPrefix}/environments/:environmentName`;
   const pkg = `${env}/packages/:packageName`;

   registerStatusAndThemeRoutes(app, apiPrefix, c);
   registerWatchModeRoutes(app, apiPrefix, pkg, c);
   registerEnvironmentRoutes(app, apiPrefix, env, c);
   registerConnectionRoutes(app, apiPrefix, env, pkg, c);
   registerPackageRoutes(app, apiPrefix, env, pkg, c);
   registerQueryRoutes(app, pkg, c);
   registerMaterializationRoutes(app, pkg, c);
   registerTestRoutes(app, pkg, c);
   // Deprecated: the admin API's catalog resources replace them.
   registerStorageDestinationRoutes(
      app,
      apiPrefix,
      c.storageDestinationController,
   );
}

function registerStatusAndThemeRoutes(
   app: express.Express,
   apiPrefix: string,
   { environmentStore, themeStore, themeController }: AppServices,
): void {
   app.get(
      `${apiPrefix}/status`,
      apiRoute(async (req) => {
         // Packages still loading for the first time are listed only on request:
         // a listed package has always meant one that can serve here, and only a
         // caller that reads `Package.status` can tell the two apart.
         const status = await environmentStore.getStatus({
            includeLoading: booleanParam(req, "includeLoading"),
         });
         // The theme rides along to save the SDK a round trip; `{}` means no
         // overrides. Before storage is ready (themeStore.get() throws) it
         // reports `{}` rather than 500 an endpoint the control plane polls;
         // GET /theme answers 503 in that window instead.
         const theme = themeStore.isReady()
            ? await themeStore.get()
            : undefined;
         return { ...status, theme: theme ?? {} };
      }),
   );

   app.get(
      `${apiPrefix}/theme`,
      apiRoute(() => {
         if (!themeStore.isReady()) {
            // 503, not 200 with an empty theme, so the Theme Editor's load stays
            // in an error state and never adopts {} as the saved baseline, which
            // would let a later edit auto-save {} over the persisted theme.
            throw new ServiceUnavailableError(
               "Theme storage is still initializing. Retry shortly.",
            );
         }
         return themeController.getTheme();
      }),
   );
   app.put(
      `${apiPrefix}/theme`,
      apiRoute((req) => themeController.putTheme(req.body)),
   );
   app.delete(
      `${apiPrefix}/theme`,
      apiRoute(() => themeController.resetTheme()),
   );
}

function registerWatchModeRoutes(
   app: express.Express,
   apiPrefix: string,
   pkg: string,
   { environmentStore, watchModeController }: AppServices,
): void {
   // Deprecated here: the admin API serves watch mode, an operator's control.
   // These keep their `{ error }` failure body and empty success body.
   const watchRoute = (run: (req: express.Request) => Promise<unknown>) =>
      apiRoute(run, { errorBody: legacyErrorBody });
   app.get(
      `${apiPrefix}/watch-mode/status`,
      markDeprecated("watch_mode_routes"),
      watchRoute(async () => watchModeController.current()),
   );
   app.post(
      `${apiPrefix}/watch-mode/start`,
      markDeprecated("watch_mode_routes"),
      watchRoute(async (req) => {
         await watchModeController.watch(req.body.environmentName ?? "");
      }),
   );
   app.post(
      `${apiPrefix}/watch-mode/stop`,
      markDeprecated("watch_mode_routes"),
      watchRoute(() => watchModeController.unwatch()),
   );

   // Live-reload SSE for in-package HTML dashboards. It never starts watch
   // mode, so an arbitrary fetch cannot mutate global watch state; it reports
   // the env's watch state in a `mode` event and fans out change events. Names
   // are validated before any lookup, so `%2e%2e` never reaches the store.
   let sseConnectionCount = 0;
   app.get(`${pkg}/events`, async (req: express.Request, res) => {
      const envName = req.params.environmentName;
      const pkgName = req.params.packageName;
      try {
         const ref = parsePackageRef({
            environmentName: envName,
            packageName: pkgName,
            versionId: req.query.versionId,
         });
         const environment = await environmentStore.getEnvironment(
            ref.environment,
            false,
         );
         // 404 if missing; 404/410 for a version it does not serve.
         await environment.getPackage(ref.package, false, {
            versionId: ref.version,
         });
      } catch (error) {
         sendRouteError(res, error as Error, logRefusal(req, error as Error));
         return;
      }

      if (sseConnectionCount >= maxSseConnections) {
         const full = new AdmissionRefusedError(
            "Too many live-reload connections; try again shortly.",
         );
         sendRouteError(res, full, logRefusal(req, full));
         return;
      }
      sseConnectionCount++;

      res.set({
         "content-type": "text/event-stream",
         "cache-control": "no-cache",
         connection: "keep-alive",
         // Disable proxy/CDN buffering so events flush immediately.
         "x-accel-buffering": "no",
      });
      res.flushHeaders();

      const watching = watchModeController.isWatching(envName);
      const key = `${envName}/${pkgName}`;
      // Every event's id is the package's change count after it, so a page
      // that reconnects can tell whether a change was sent while it had no
      // stream open.
      res.write(
         `event: hello\nid: ${watchModeController.changeCount(key)}\ndata: connected\n\n`,
      );
      res.write(`event: mode\ndata: ${watching ? "enabled" : "disabled"}\n\n`);

      const send = (change: WatchedChange) => {
         res.write(
            `event: changed\nid: ${watchModeController.changeCount(key)}\ndata: ${liveReloadEventData(change)}\n\n`,
         );
      };
      watchModeController.events.on(key, send);
      // Keep the connection alive through idle proxies.
      const heartbeat = setInterval(() => {
         res.write(": heartbeat\n\n");
      }, 25000);
      // "close" covers clean and abrupt disconnects on Node >= 20.
      req.on("close", () => {
         clearInterval(heartbeat);
         watchModeController.events.off(key, send);
         sseConnectionCount--;
      });
   });
}

function registerEnvironmentRoutes(
   app: express.Express,
   apiPrefix: string,
   env: string,
   { environmentStore }: AppServices,
): void {
   app.get(
      `${apiPrefix}/environments`,
      apiRoute((req) => {
         assertNoCollectionReload(
            req,
            `${apiPrefix}/environments/{environmentName}`,
         );
         return environmentStore.listEnvironments();
      }),
   );

   app.post(
      `${apiPrefix}/environments`,
      apiRoute(async (req) => {
         // Redacted like every body-bearing log line: the body carries
         // connection and storage-destination configs.
         logger.info("Adding environment", { body: redactSensitive(req.body) });
         // Strict here, where the author is waiting (`addEnvironment` is
         // lenient for boot and restore): a destination this body fails to
         // describe must not come back as a 200 that quietly omits it.
         const destinations = processStorageDestinationsOrThrow(
            req.body?.storageDestinations ?? [],
         );
         // Before the store does any disk work for an environment this refuses.
         refuseListedDestinationSchema(
            Array.isArray(req.body?.connections) ? req.body.connections : [],
            destinations,
         );
         const environment = await environmentStore.addEnvironment(req.body);
         return environment.serialize();
      }),
   );

   app.get(
      env,
      apiRoute(async (req, res) => {
         const reload = booleanParam(req, "reload");
         if (reload) {
            // Deprecated: re-reads the config file's environment block. No
            // client calls it, v1 has no environment reload, and removal waits
            // on this count reading zero.
            deprecatedResponse(res, "environment_reload");
         }
         const environment = await environmentStore.getEnvironment(
            parseEnvironmentName(req.params.environmentName),
            reload,
         );
         return environment.serialize();
      }),
   );

   app.patch(
      env,
      apiRoute(async (req) => {
         // The environment the URL names, which a gateway authorizes by;
         // a body naming another is refused (updateEnvironment).
         const environment = await environmentStore.updateEnvironment(
            req.params.environmentName,
            req.body ?? {},
         );
         return environment.serialize();
      }),
   );

   app.delete(
      env,
      apiRoute(async (req) => {
         const environment = await environmentStore.deleteEnvironment(
            req.params.environmentName,
         );
         return environment?.serialize();
      }),
   );
}

function registerConnectionRoutes(
   app: express.Express,
   apiPrefix: string,
   env: string,
   pkg: string,
   { connectionController, querySlots }: AppServices,
): void {
   const conn = `${env}/connections/:connectionName`;
   const pkgConn = `${pkg}/connections/:connectionName`;

   app.get(
      `${env}/connections`,
      apiRoute((req) =>
         connectionController.listConnections(req.params.environmentName),
      ),
   );
   app.get(
      conn,
      apiRoute((req) =>
         connectionController.getConnection(
            req.params.environmentName,
            req.params.connectionName,
         ),
      ),
   );
   app.post(
      conn,
      apiRoute(
         (req) =>
            connectionController.addConnection(
               req.params.environmentName,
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
            req.params.environmentName,
            req.params.connectionName,
            req.body,
         ),
      ),
   );
   app.delete(
      conn,
      apiRoute((req) =>
         connectionController.deleteConnection(
            req.params.environmentName,
            req.params.connectionName,
         ),
      ),
   );
   app.post(
      `${apiPrefix}/connections/test`,
      apiRoute((req) =>
         connectionController.testConnectionConfiguration(req.body),
      ),
   );

   // Schema browsing, environment-wide and per package. `duckdb` is
   // per-package; other names fall through to the environment's connections
   // via the package's MalloyConfig wrapper.
   for (const [prefix, scoped] of [
      [conn, false],
      [pkgConn, true],
   ] as const) {
      const packageName = (req: express.Request) =>
         scoped ? req.params.packageName : undefined;
      // A package-scoped route reads the version its request names.
      const versionId = (req: express.Request) =>
         scoped ? versionRefOf(req) : VersionRef.LATEST;
      app.get(
         `${prefix}/schemas`,
         apiRoute((req) =>
            connectionController.listSchemas(
               req.params.environmentName,
               req.params.connectionName,
               packageName(req),
               versionId(req),
            ),
         ),
      );
      app.get(
         `${prefix}/schemas/:schemaName/tables`,
         apiRoute((req) =>
            connectionController.listTables(
               req.params.environmentName,
               req.params.connectionName,
               req.params.schemaName,
               normalizeQueryArray(req.query.tableNames),
               packageName(req),
               versionId(req),
            ),
         ),
      );
      app.get(
         `${prefix}/schemas/:schemaName/tables/:tablePath`,
         apiRoute((req) =>
            connectionController.getTable(
               req.params.environmentName,
               req.params.connectionName,
               req.params.schemaName,
               req.params.tablePath,
               packageName(req),
               versionId(req),
               { include: includeParam(req, TABLE_INCLUDES) },
            ),
         ),
      );
      // Metadata only, never a row; a stats read may count, and every one
      // loads a catalog, so it holds a query slot like a query, taken in the
      // controller once the connection is known.
      app.get(
         `${prefix}/schemas/:schemaName/tables/:tablePath/stats`,
         apiRoute((req, res) =>
            connectionController.getTableStats(
               req.params.environmentName,
               req.params.connectionName,
               req.params.schemaName,
               req.params.tablePath,
               packageName(req),
               versionId(req),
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
   }

   // SQL against a connection runs live database work (a DESCRIBE, a query, a
   // temp table), so each is admission-controlled like a Malloy query.
   const bothScopes = (
      suffix: string,
      handler: (
         req: express.Request,
         packageName: string | undefined,
         versionId: VersionRef,
         signal: AbortSignal,
      ) => Promise<unknown>,
   ) => {
      // A client that goes away cancels the statement it started, where the
      // driver allows. A statement the driver cannot stop keeps the slot until
      // it settles (holdQuerySlotUntil, through raceStatementAbort).
      app.post(
         `${conn}${suffix}`,
         querySlots.middleware,
         querySlots.guard(
            apiRoute((req, res) =>
               handler(
                  req,
                  undefined,
                  VersionRef.LATEST,
                  disconnectSignal(res),
               ),
            ),
         ),
      );
      app.post(
         `${pkgConn}${suffix}`,
         querySlots.middleware,
         querySlots.guard(
            apiRoute((req, res) =>
               handler(
                  req,
                  req.params.packageName,
                  versionRefOf(req),
                  disconnectSignal(res),
               ),
            ),
         ),
      );
   };
   // A proxy's extract describe (service/extracts/proxy_describe.ts): this
   // server's connection describes an extract query whose origin it is.
   // Environment-scoped only, as a proxy names an environment's connection.
   app.post(
      `${conn}/extractDescribe`,
      querySlots.middleware,
      querySlots.guard(
         apiRoute((req) =>
            connectionController.describeExtract(
               req.params.environmentName,
               req.params.connectionName,
               req.body,
            ),
         ),
      ),
   );
   bothScopes("/sqlSource", (req, packageName, versionId, signal) =>
      connectionController.getConnectionSqlSource(
         req.params.environmentName,
         req.params.connectionName,
         req.body.sqlStatement as string,
         packageName,
         versionId,
         signal,
      ),
   );
   bothScopes("/sqlQuery", (req, packageName, versionId, signal) =>
      connectionController.getConnectionQueryData(
         req.params.environmentName,
         req.params.connectionName,
         req.body.sqlStatement as string,
         req.body?.options as string,
         packageName,
         {
            queryMetadata: req.body?.queryMetadata,
            queryClass: req.body?.queryClass,
         },
         versionId,
         accessIdentityOf(req.headers),
         signal,
      ),
   );
   bothScopes("/sqlTemporaryTable", (req, packageName, versionId, signal) =>
      connectionController.getConnectionTemporaryTable(
         req.params.environmentName,
         req.params.connectionName,
         req.body.sqlStatement as string,
         packageName,
         versionId,
         accessIdentityOf(req.headers),
         signal,
      ),
   );
}

/**
 * The `givens` query parameter, a JSON object the trusted tier sets for the
 * caller, so a model read can omit sources the caller cannot enter (see
 * service/discovery_lock.ts). `undefined` when absent.
 */
function givensParam(
   req: express.Request,
): Record<string, GivenValue> | undefined {
   const raw = req.query.givens;
   if (raw === undefined) return undefined;
   if (typeof raw === "string") {
      try {
         const parsed = JSON.parse(raw) as unknown;
         if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
            return parsed as Record<string, GivenValue>;
         }
      } catch {
         // fall through to the 400
      }
   }
   throw new BadRequestError("givens must be one JSON object");
}

/** The `skills` query value of a set or workflow read: `full` (the default) or `summary`; any other shape is a 400. */
function skillsViewParam(req: express.Request): "full" | "summary" {
   const skills = req.query.skills ?? "full";
   if (skills !== "full" && skills !== "summary") {
      throw new BadRequestError(
         `'skills' must be 'full' or 'summary', got ${JSON.stringify(skills)}.`,
      );
   }
   return skills;
}

function registerPackageRoutes(
   app: express.Express,
   apiPrefix: string,
   env: string,
   pkg: string,
   c: AppServices,
): void {
   const {
      packageController,
      modelController,
      skillController,
      reportController,
      environmentStore,
      versionController,
      querySlots,
   } = c;

   app.get(
      `${env}/packages`,
      apiRoute((req) => {
         assertListingTakesNoVersionId(req.query.versionId);
         assertNoCollectionReload(
            req,
            `${apiPrefix}/environments/${req.params.environmentName}/packages/{packageName}`,
         );
         return packageController.listPackages(req.params.environmentName);
      }),
   );
   app.post(
      `${env}/packages`,
      apiRoute(
         async (req, _res, disconnect) => {
            // One deadline from the request's arrival to the commit, which
            // the client's going away also cancels (package_load_deadline.ts).
            const startedAt = performance.now();
            const dryRun = booleanParam(req, "dryRun");
            // Only a label for the load's messages: the controller validates
            // the name itself, so a body that is not a string answers 400.
            const packageName = loadLabelOf(req.body?.name);
            const load = <T>(fn: () => Promise<T>) =>
               withRequestLoadDeadline(packageName, disconnect, fn, startedAt);
            if (dryRun) {
               return load(() =>
                  packageController.dryRunPackage(
                     req.params.environmentName,
                     req.body,
                     optionalBooleanParam(req, "strict"),
                  ),
               );
            }
            const added = await load(() =>
               packageController.addPackage(
                  req.params.environmentName,
                  req.body,
                  optionalBooleanParam(req, "strict"),
               ),
            );
            // The same metadata as before for a package with no versions; a
            // published version also carries the package's current `latest`.
            if (!added) return undefined;
            const environment = await environmentStore.getEnvironment(
               parseEnvironmentName(req.params.environmentName),
               false,
            );
            // A publish also answers what the version reads and the contract
            // it captured (docs/inputs.md, §2).
            return {
               ...(await environment.describePackage(added)),
               ...added.inputsAnswer(),
            };
         },
         { cancelOnDisconnect: true },
      ),
   );
   // A package's published versions, their lifecycle and its `latest`.
   registerVersionRoutes(app, pkg, versionController);
   app.get(
      pkg,
      apiRoute(
         (req, _res, disconnect) => {
            const startedAt = performance.now();
            const reload = booleanParam(req, "reload");
            // A reload's input-contract requests (docs/inputs.md, §2), passed
            // only when asked for.
            const strict = booleanParam(req, "strict");
            const contractLocation = requestContractLocation(
               req.query.contractLocation,
            );
            const get = () =>
               strict || contractLocation
                  ? packageController.getPackage(
                       req.params.environmentName,
                       req.params.packageName,
                       reload,
                       versionRefOf(req),
                       { strict, contractLocation },
                    )
                  : packageController.getPackage(
                       req.params.environmentName,
                       req.params.packageName,
                       reload,
                       versionRefOf(req),
                    );
            // A reload is a load: one deadline from the request's arrival,
            // which the client's going away also cancels.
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
   // Deprecated (see setPackagePatchDeprecationHeaders), and kept working.
   app.patch(
      pkg,
      apiRoute((req, res) => {
         setPackagePatchDeprecationHeaders(res);
         return packageController.updatePackage(
            req.params.environmentName,
            req.params.packageName,
            req.body,
         );
      }),
   );
   app.delete(
      pkg,
      apiRoute((req) =>
         packageController.deletePackage(
            req.params.environmentName,
            req.params.packageName,
         ),
      ),
   );

   app.get(
      `${pkg}/models`,
      apiRoute((req) => {
         const includeHiddenFilesAndSources = includeHiddenParam(
            req,
            isRestIncludeHiddenFilesAndSources(),
         );
         return modelController.listModels(
            req.params.environmentName,
            req.params.packageName,
            { includeHiddenFilesAndSources, versionId: versionRefOf(req) },
         );
      }),
   );
   app.get(
      `${pkg}/models/*?`,
      apiRoute(async (req, res) => {
         const includeHiddenFilesAndSources = includeHiddenParam(
            req,
            isRestIncludeHiddenFilesAndSources(),
         );
         const givens = givensParam(req);
         // Absent: every part, as a read has always been answered; empty
         // (`include=`): no larger part; else the parts it lists.
         const include =
            req.query.include === undefined
               ? undefined
               : req.query.include === ""
                 ? new Set<ModelReadInclude>()
                 : includeParam(req, MODEL_READ_INCLUDES);
         const model = await modelController.getModel(
            req.params.environmentName,
            req.params.packageName,
            wildcardParam(req),
            {
               includeHiddenFilesAndSources,
               versionId: versionRefOf(req),
               ...(givens ? { givens } : {}),
               ...(include ? { include } : {}),
            },
         );
         // A conditional read (v1's rule): Express tags the body (`ETag`) and
         // answers a matching `If-None-Match` 304 with no body; this has a
         // client or cache ask again before reusing it, since the model under
         // one version can change with a reload.
         res.setHeader("Cache-Control", "private, no-cache");
         return model;
      }),
   );

   app.get(
      `${pkg}/skills`,
      apiRoute((req) =>
         skillController.listSkills(
            req.params.environmentName,
            req.params.packageName,
            versionRefOf(req),
         ),
      ),
   );
   app.get(
      `${pkg}/skills/:skillName`,
      apiRoute((req) =>
         skillController.getSkill(
            req.params.environmentName,
            req.params.packageName,
            req.params.skillName,
            versionRefOf(req),
         ),
      ),
   );
   // A package's sub-resources, each read for the version `versionId` names.
   const packageReads: [
      string,
      (
         environmentName: string,
         packageName: string,
         versionId: VersionRef,
      ) => Promise<unknown>,
   ][] = [
      [
         "status",
         (e, p, v) => packageController.getPackageServingState(e, p, v),
      ],
      [
         "build-plan",
         (e, p, v) => packageController.getPackageBuildPlan(e, p, v),
      ],
      [
         "classification",
         (e, p, v) => packageController.getPackageClassification(e, p, v),
      ],
      [
         "embedding-index",
         (e, p, v) => packageController.getPackageEmbeddingIndex(e, p, v),
      ],
   ];
   app.get(
      `${pkg}/entities`,
      apiRoute((req) => {
         const includeHiddenFilesAndSources = includeHiddenParam(
            req,
            isRestIncludeHiddenFilesAndSources(),
         );
         return packageController.getPackageEntities(
            req.params.environmentName,
            req.params.packageName,
            versionRefOf(req),
            includeHiddenFilesAndSources,
         );
      }),
   );
   for (const [resource, read] of packageReads) {
      app.get(
         `${pkg}/${resource}`,
         apiRoute((req) =>
            read(
               req.params.environmentName,
               req.params.packageName,
               versionRefOf(req),
            ),
         ),
      );
   }
   app.get(
      `${pkg}/workflows`,
      apiRoute((req) =>
         skillController.listWorkflows(
            req.params.environmentName,
            req.params.packageName,
            versionRefOf(req),
         ),
      ),
   );
   app.get(
      `${pkg}/workflows/:workflowName`,
      apiRoute((req) =>
         skillController.getWorkflow(
            req.params.environmentName,
            req.params.packageName,
            req.params.workflowName,
            skillsViewParam(req),
            versionRefOf(req),
         ),
      ),
   );
   app.get(
      `${pkg}/skill-sets`,
      apiRoute((req) =>
         skillController.listSkillSets(
            req.params.environmentName,
            req.params.packageName,
            versionRefOf(req),
         ),
      ),
   );
   app.get(
      `${pkg}/skill-sets/:skillSetName`,
      apiRoute((req) =>
         skillController.getSkillSet(
            req.params.environmentName,
            req.params.packageName,
            req.params.skillSetName,
            skillsViewParam(req),
            versionRefOf(req),
         ),
      ),
   );
   // A skill set file path carries slashes, so it is a wildcard rather than a
   // named parameter. Express has already decoded the wildcard; decoding again
   // throws on a bare %.
   app.get(
      `${pkg}/skill-sets/:skillSetName/skills/*`,
      apiRoute((req) =>
         skillController.getSkillSetFile(
            req.params.environmentName,
            req.params.packageName,
            req.params.skillSetName,
            wildcardParam(req) ?? "",
            versionRefOf(req),
         ),
      ),
   );

   app.put(
      `${pkg}/models/*?`,
      // A save compiles and reloads under the package lock, more work than
      // one /compile. Ungated it would also convoy: slot-holding compiles on
      // the package would pile up behind a save holding the mutex.
      querySlots.middleware,
      querySlots.guard(reportWriteRoute(reportController)),
   );
   app.get(
      `${pkg}/reports`,
      timeReportRead("list"),
      apiRoute((req) =>
         reportController.listReports(
            req.params.environmentName,
            req.params.packageName,
            versionRefOf(req),
         ),
      ),
   );
   app.get(
      `${pkg}/reports/*`,
      timeReportRead("get"),
      apiRoute((req) =>
         reportController.getReport(
            req.params.environmentName,
            req.params.packageName,
            wildcardParam(req),
            versionRefOf(req),
         ),
      ),
   );
}

function registerQueryRoutes(
   app: express.Express,
   pkg: string,
   {
      queryController,
      databaseController,
      compileController,
      querySlots,
   }: AppServices,
): void {
   const recordRefusal = (req: express.Request, error: Error) =>
      queryController.recordRefusal(
         req.params.environmentName,
         req.params.packageName,
         wildcardParam(req),
         req.body ?? {},
         accessIdentityOf(req.headers),
         error,
      );
   app.post(
      `${pkg}/models/*?/query`,
      querySlots.middleware,
      querySlots.guard(async (req: express.Request, res: express.Response) => {
         let includeHiddenFilesAndSources: boolean;
         let timeoutMs: number | undefined;
         try {
            includeHiddenFilesAndSources = includeHiddenParam(
               req,
               isRestIncludeHiddenFilesAndSources(),
            );
            timeoutMs = requestTimeoutMs(req.body?.timeoutMs);
         } catch (error) {
            await recordRefusal(req, error as Error);
            sendRouteError(
               res,
               error as Error,
               logRefusal(req, error as Error),
            );
            return;
         }

         // A client that goes away (a superseded dashboard tile, a closed tab)
         // cancels its query: the concurrency slot is released on `close`, so
         // the query must not keep running past it.
         const disconnected = new AbortController();
         res.on("close", () => {
            if (!res.writableFinished)
               disconnected.abort(new Error("client disconnected"));
         });

         try {
            const filterParams = (req.body.filterParams ??
               req.body.sourceFilters) as
               | Record<string, string | string[]>
               | undefined;
            const bypassFilters =
               req.body.bypassFilters === true ? true : undefined;
            const result = await queryController.getQuery({
               environmentName: req.params.environmentName,
               packageName: req.params.packageName,
               modelPath: wildcardParam(req),
               sourceName: req.body.sourceName,
               queryName: req.body.queryName,
               query: req.body.query,
               compactJson: req.body.compactJson === true,
               filterParams,
               bypassFilters,
               givens: req.body.givens,
               queryMetadata: req.body?.queryMetadata,
               queryClass: req.body?.queryClass,
               versionId: queryVersionRefOf(req),
               // Disables the author's `#(authorize)` gates. From a header, never
               // the body, and nothing here bounds who may send it: the
               // deployment must strip it at its edge. See
               // docs/authorize-bypass-deployment.md.
               bypassAuthorize: readBypassAuthorize(req),
               includeHiddenFilesAndSources,
               clientSignal: disconnected.signal,
               ...(timeoutMs !== undefined ? { timeoutMs } : {}),
               // For the access record: who the gateway says is asking, and the
               // trace this request belongs to. See docs/access-record.md.
               identity: accessIdentityOf(req.headers),
            });
            setFilterDeprecationHeaders(res, { filterParams, bypassFilters });
            res.status(200).json(result);
         } catch (error) {
            // Nobody is waiting for the answer: not worth a log line. Ended
            // all the same, so the query stops counting as running.
            if (disconnected.signal.aborted) {
               res.end();
               return;
            }
            sendRouteError(
               res,
               error as Error,
               logRefusal(req, error as Error),
            );
         }
      }),
      recordGateRefusal(recordRefusal),
   );

   app.get(
      `${pkg}/databases`,
      apiRoute((req) =>
         databaseController.listDatabases(
            req.params.environmentName,
            req.params.packageName,
            versionRefOf(req),
         ),
      ),
   );

   app.post(
      `${pkg}/models/*?/compile`,
      // Compile runs real Malloy compilation (and resolves source schemas
      // against the connection), so it is admission-controlled like a query.
      querySlots.middleware,
      querySlots.guard(
         apiRoute((req) =>
            compileController.compile(
               req.params.environmentName,
               req.params.packageName,
               wildcardParam(req),
               req.body.source,
               req.body.includeSql === true,
               req.body.givens as Record<string, GivenValue> | undefined,
               // compileSource rejects an invalid scope with a 400.
               req.body.scope ?? "append",
               versionRefOf(req),
               req.body.files,
            ),
         ),
      ),
   );
}

/**
 * Data runs of a package version's `#(test)` notes (docs/testing.md,
 * "Running tests on a server"): start one as a job (201, like a
 * materialization), list and read them, and read the latest result of each
 * test. A run runs in the background; its record answers `running` until it
 * ends. The body's `versionId` names the version, or the query's does.
 */
function registerTestRoutes(
   app: express.Express,
   pkg: string,
   { testRunService }: AppServices,
): void {
   const reader = (req: express.Request) => ({
      caller: accessIdentityOf(req.headers).caller,
      bypass: readBypassAuthorize(req) === true,
   });
   app.post(
      `${pkg}/test-runs`,
      apiRoute(
         (req) =>
            testRunService.start(
               req.params.environmentName,
               req.params.packageName,
               createBodyWithVersionId(req),
               "rest",
               accessIdentityOf(req.headers).caller,
               readBypassAuthorize(req) === true,
            ),
         { status: 201 },
      ),
   );
   app.get(
      `${pkg}/test-runs`,
      apiRoute((req) =>
         testRunService.list(
            req.params.environmentName,
            req.params.packageName,
            {
               limit: limitParam(req),
               offset: offsetParam(req),
               versionId: versionRefOf(req),
               status: req.query.status,
            },
            reader(req),
         ),
      ),
   );
   app.get(
      `${pkg}/test-runs/:runId`,
      apiRoute(async (req) =>
         testRunService.get(
            req.params.environmentName,
            req.params.packageName,
            req.params.runId,
            reader(req),
         ),
      ),
   );
   app.get(
      `${pkg}/test-results`,
      apiRoute((req) =>
         testRunService.latest(
            req.params.environmentName,
            req.params.packageName,
            versionRefOf(req),
            reader(req),
         ),
      ),
   );
}

function registerMaterializationRoutes(
   app: express.Express,
   pkg: string,
   { materializationController }: AppServices,
): void {
   // Package-scoped: a materialization is a run of one package's persist
   // sources and cannot exist without a package.
   const materializations = `${pkg}/materializations`;
   const materialization = `${materializations}/:materializationId`;

   app.post(
      materializations,
      apiRoute(
         (req) =>
            materializationController.createMaterialization(
               req.params.environmentName,
               req.params.packageName,
               createBodyWithVersionId(req),
            ),
         { status: 201 },
      ),
   );
   app.get(
      materializations,
      apiRoute((req) =>
         materializationController.listMaterializations(
            req.params.environmentName,
            req.params.packageName,
            {
               limit: limitParam(req),
               offset: offsetParam(req),
               versionId: versionRefOf(req),
            },
         ),
      ),
   );
   app.get(
      materialization,
      apiRoute((req) =>
         materializationController.getMaterialization(
            req.params.environmentName,
            req.params.packageName,
            req.params.materializationId,
            versionRefOf(req),
         ),
      ),
   );
   app.post(
      materialization,
      apiRoute((req) => {
         const action = req.query.action;
         if (action !== "cancel") {
            throw new BadRequestError(
               `Unsupported action '${String(action ?? "")}'. Expected 'cancel'.`,
            );
         }
         return materializationController.stopMaterialization(
            req.params.environmentName,
            req.params.packageName,
            req.params.materializationId,
            versionRefOf(req),
         );
      }),
   );
   // A guarded drop of one table a run of the package built on one of its
   // connections; MaterializationService.dropMaterializedTable decides it.
   // On the package's connections, not under a run: the run's record may be
   // gone already. No legacy /projects alias.
   app.delete(
      `${pkg}/connections/:connectionName/materializedTables/:tableName`,
      apiRoute(async (req, res) => {
         const materializationId = req.query.materializationId;
         if (
            materializationId !== undefined &&
            (typeof materializationId !== "string" || materializationId === "")
         ) {
            throw new BadRequestError(
               `Invalid materializationId ${JSON.stringify(materializationId)}: ` +
                  `expected one run id. Fix: ${req.method} ${req.path}` +
                  `?materializationId=<id>, or omit it.`,
            );
         }
         await materializationController.dropMaterializedTable(
            req.params.environmentName,
            req.params.packageName,
            req.params.connectionName,
            req.params.tableName,
            {
               ...(materializationId !== undefined
                  ? { materializationId }
                  : {}),
               versionId: versionRefOf(req),
            },
         );
         res.status(204).send();
      }),
   );
   // The same guarded drop for a table in a storage destination (an
   // extract's generation table); MaterializationService
   // .dropStorageMaterializedTable decides it.
   app.delete(
      `${pkg}/storageDestinations/:destinationName/materializedTables/:tableName`,
      apiRoute(async (req, res) => {
         const materializationId = req.query.materializationId;
         if (
            materializationId !== undefined &&
            (typeof materializationId !== "string" || materializationId === "")
         ) {
            throw new BadRequestError(
               `Invalid materializationId ${JSON.stringify(materializationId)}: ` +
                  `expected one run id. Fix: ${req.method} ${req.path}` +
                  `?materializationId=<id>, or omit it.`,
            );
         }
         await materializationController.dropStorageMaterializedTable(
            req.params.environmentName,
            req.params.packageName,
            req.params.destinationName,
            req.params.tableName,
            {
               ...(materializationId !== undefined
                  ? { materializationId }
                  : {}),
               versionId: versionRefOf(req),
            },
         );
         res.status(204).send();
      }),
   );
   app.delete(
      materialization,
      apiRoute(async (req, res) => {
         assertNoDropTables(req);
         await materializationController.deleteMaterialization(
            req.params.environmentName,
            req.params.packageName,
            req.params.materializationId,
            { versionId: versionRefOf(req) },
         );
         res.status(204).send();
      }),
   );
}
