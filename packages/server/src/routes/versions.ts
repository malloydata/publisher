// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type express from "express";
import type { VersionController } from "../controller/version.controller";
import { BadRequestError, PackageVersionError } from "../errors";
import { isLegacyManifestPatch } from "./legacy_package_name";
import { assertSafePackageName } from "../path_safety";
import { apiRoute, logRefusal, sendRouteError } from "./json_route";
import { assertNoDryRun } from "./route_params";

/**
 * The versions routes, registered on the app's route table like every other
 * `/api/v0` route: each answers through {@link apiRoute}, so a refusal is
 * logged once at `warn` and a failure once at `error`.
 */
export function registerVersionRoutes(
   app: express.Express,
   pkg: string,
   controller: VersionController,
): void {
   const route = (run: (req: express.Request) => Promise<unknown>) =>
      apiRoute((req) => {
         assertSafePackageName(req.params.packageName);
         return run(req);
      });
   const write = (run: (req: express.Request) => Promise<unknown>) =>
      route((req) => {
         assertNoDryRun(req);
         return run(req);
      });

   app.get(
      `${pkg}/versions`,
      route((req) =>
         controller.listVersions(
            req.params.environmentName,
            req.params.packageName,
         ),
      ),
   );
   app.get(
      `${pkg}/versions/:version`,
      route((req) =>
         controller.getVersion(
            req.params.environmentName,
            req.params.packageName,
            req.params.version,
         ),
      ),
   );
   app.patch(
      `${pkg}/versions/:version`,
      write((req) =>
         controller.updateVersion(
            req.params.environmentName,
            req.params.packageName,
            req.params.version,
            req.body,
         ),
      ),
   );
   app.delete(
      `${pkg}/versions/:version`,
      write((req) =>
         controller.deleteVersion(
            req.params.environmentName,
            req.params.packageName,
            req.params.version,
         ),
      ),
   );
   app.get(
      `${pkg}/versions/:version/inputs`,
      route((req) =>
         controller.getInputs(
            req.params.environmentName,
            req.params.packageName,
            req.params.version,
         ),
      ),
   );
   app.get(
      `${pkg}/versions/:version/contract`,
      route((req) =>
         controller.getContract(
            req.params.environmentName,
            req.params.packageName,
            req.params.version,
         ),
      ),
   );
   app.put(
      `${pkg}/versions/:version/inputs`,
      write((req) =>
         controller.putInputs(
            req.params.environmentName,
            req.params.packageName,
            req.params.version,
            req.body,
         ),
      ),
   );
   app.post(
      `${pkg}/versions/:version/checks`,
      route((req) =>
         controller.checkInputs(
            req.params.environmentName,
            req.params.packageName,
            req.params.version,
            req.body,
         ),
      ),
   );
   // A host reads this route's answer to decide whether to resend: every 400 the
   // request itself earns says so with `INVALID_REQUEST`, as the not-found 404s
   // name what is missing. A version id and a manifest that cannot be read keep
   // their own reasons.
   const manifestPath = `${pkg}/versions/:version/manifest`;
   const refuseBadBody: express.ErrorRequestHandler = (err, req, res, next) => {
      const status = (err as { status?: unknown } | null)?.status;
      if (status !== 400) return next(err);
      // A body the parser refused never reaches the route.
      const refused = new PackageVersionError(
         "INVALID_REQUEST",
         (err as Error).message,
      );
      return sendRouteError(res, refused, logRefusal(req, refused));
   };
   app.use(manifestPath, refuseBadBody);
   app.put(
      manifestPath,
      apiRoute(async (req) => {
         try {
            assertSafePackageName(req.params.packageName);
            assertNoDryRun(req);
            return await controller.setManifest(
               req.params.environmentName,
               req.params.packageName,
               req.params.version,
               req.body,
               {
                  legacyPatch: isLegacyManifestPatch(req),
                  json: Boolean(req.is("application/json")),
               },
            );
         } catch (error) {
            // Only a plain refusal of the request: a subclass (an unreadable
            // contract, an extract declaration refusal) names its own reason.
            if (
               error instanceof BadRequestError &&
               error.constructor === BadRequestError
            ) {
               throw new PackageVersionError("INVALID_REQUEST", error.message);
            }
            throw error;
         }
      }),
   );
   app.put(
      `${pkg}/latest`,
      write((req) =>
         controller.setLatest(
            req.params.environmentName,
            req.params.packageName,
            req.body,
         ),
      ),
   );
}
