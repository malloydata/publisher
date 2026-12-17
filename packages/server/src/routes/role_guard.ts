// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The main API of a `role: build` process answers only the routes a host
 * drives (BUILD_ROUTES); every other request is refused 403
 * `ROLE_NOT_SERVING`. An allowlist, so a route added later is refused until
 * someone lists it here.
 */

import type express from "express";
import { API_PREFIX } from "../constants";
import { RoleNotServingError } from "../errors";
import { logRefusal, sendRouteError } from "./json_route";

export interface BuildRoute {
   method: "GET" | "POST" | "PATCH" | "PUT";
   /** The path, `:name` standing for any one non-empty segment. */
   path: string;
}

const ENV = `${API_PREFIX}/environments/:environmentName`;
const PKG = `${ENV}/packages/:packageName`;

/** Every route a build process answers: the whole list, and all the guard consults. */
export const BUILD_ROUTES: readonly BuildRoute[] = [
   { method: "GET", path: "/health" },
   { method: "GET", path: "/health/liveness" },
   { method: "GET", path: "/health/readiness" },
   { method: "GET", path: "/metrics" },
   // The server status, read after an install; the package status stays refused.
   { method: "GET", path: `${API_PREFIX}/status` },
   { method: "POST", path: `${API_PREFIX}/environments` },
   // A re-push of a storage destination the first push missed.
   { method: "PATCH", path: ENV },
   { method: "POST", path: `${ENV}/packages` },
   // The control plane reads the plan before it creates a build, and falls back only on a 404.
   { method: "GET", path: `${PKG}/build-plan` },
   // The manifest bind. A legacy `PATCH …/packages/<pkg>___<version>` reaches it
   // too, rewritten before this guard judges it; `PATCH ${PKG}` stays refused.
   { method: "PUT", path: `${PKG}/versions/:version/manifest` },
   { method: "POST", path: `${PKG}/materializations` },
   { method: "GET", path: `${PKG}/materializations/:materializationId` },
   // Cancel: the handler takes only `?action=cancel`.
   { method: "POST", path: `${PKG}/materializations/:materializationId` },
];

/** The path without trailing slashes, split on `/`: a loop, not a regex, so a run of slashes the caller chose costs one pass. */
function segments(path: string): string[] {
   let end = path.length;
   while (end > 0 && path.charCodeAt(end - 1) === 47) end--;
   return path.slice(0, end).split("/");
}

const ROUTE_SEGMENTS = BUILD_ROUTES.map((route) => segments(route.path));

function matches(
   route: BuildRoute,
   want: readonly string[],
   method: string,
   got: readonly string[],
): boolean {
   // Express answers HEAD from a GET route.
   if ((method === "HEAD" ? "GET" : method) !== route.method) return false;
   return (
      want.length === got.length &&
      want.every((part, i) =>
         part.startsWith(":") ? got[i] !== "" : part === got[i],
      )
   );
}

/** Whether a build process answers this request; `path` is the request path, without its query. */
export function buildAnswers(method: string, path: string): boolean {
   const got = segments(path);
   return BUILD_ROUTES.some((route, i) =>
      matches(route, ROUTE_SEGMENTS[i], method, got),
   );
}

// The legacy rewrite can turn a `/projects/*` PATCH into a listed route; `originalUrl` keeps what was sent.
const LEGACY_PROJECTS = new RegExp(`^(${API_PREFIX})?/projects(/|$)`);

export const buildRoleGuard: express.RequestHandler = (req, res, next) => {
   const sent = req.originalUrl.split("?")[0];
   if (buildAnswers(req.method, req.path) && !LEGACY_PROJECTS.test(sent)) {
      return next();
   }
   const error = new RoleNotServingError(req.method, req.path);
   sendRouteError(res, error, logRefusal(req, error));
};
