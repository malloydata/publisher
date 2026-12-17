// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The spec marks the operations a host uses (`x-audience: host`), and a
 * `role: build` process answers BUILD_ROUTES. The marks are what the host's
 * client and the build route list are to be derived from, so the two must
 * not drift: every API route a build process answers is a marked operation,
 * and every marked operation it does not answer is named here, with why.
 */

import { describe, expect, it } from "bun:test";
import { readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";
import { API_PREFIX } from "../constants";
import { BUILD_ROUTES } from "./role_guard";

const REPO_ROOT = resolve(import.meta.dir, "../../../..");
const VERBS = ["get", "post", "put", "patch", "delete"] as const;

/**
 * `{name}` and a whole `:name` segment both become `{}`, so only the shape
 * compares; a v1 custom method (`{versionId}:load`) keeps its verb.
 */
const shape = (path: string) => path.replace(/\{\w+\}|(?<=\/):\w+/g, "{}");

type Spec = { paths: Record<string, Record<string, Record<string, unknown>>> };

function readSpec(file: string): Spec {
   return parse(readFileSync(resolve(REPO_ROOT, file), "utf8")) as Spec;
}

/** `METHOD /shape` of every operation the spec marks for a host. */
function hostOperations(spec: Spec): string[] {
   const marked: string[] = [];
   for (const [path, item] of Object.entries(spec.paths)) {
      for (const verb of VERBS) {
         if (item[verb]?.["x-audience"] === "host") {
            marked.push(`${verb.toUpperCase()} ${shape(path)}`);
         }
      }
   }
   return marked.sort();
}

/** Every `x-audience` value anywhere in the spec, with where it sits. */
function audienceValues(node: unknown, at = "$"): Array<[string, unknown]> {
   if (Array.isArray(node)) {
      return node.flatMap((child, i) => audienceValues(child, `${at}[${i}]`));
   }
   if (!node || typeof node !== "object") return [];
   return Object.entries(node).flatMap(([key, child]) =>
      key === "x-audience"
         ? [[at, child] as [string, unknown]]
         : audienceValues(child, `${at}.${key}`),
   );
}

/** Build routes outside the API, which no spec declares. */
const OUTSIDE_API = [
   "GET /health",
   "GET /health/liveness",
   "GET /health/readiness",
   "GET /metrics",
];

/**
 * Host operations a build process refuses: a serving worker's, never a
 * runner's. Remove an entry when BUILD_ROUTES gains it.
 */
const HOST_NOT_BUILD = [
   // The binding record a host pushes to a serving copy, and reads back.
   "GET /environments/{}/packages/{}/versions/{}/inputs",
   "PUT /environments/{}/packages/{}/versions/{}/inputs",
   // The per-package confirmation of a version missing from /status.
   "GET /environments/{}/packages/{}/status",
   // The entities a control plane reads from a serving copy at publish.
   "GET /environments/{}/packages/{}/entities",
];

const buildRoutes = BUILD_ROUTES.map(
   (route) => `${route.method} ${shape(route.path)}`,
);
const apiBuildRoutes = buildRoutes
   .filter((route) => route.split(" ")[1].startsWith(`${API_PREFIX}/`))
   .map((route) => route.replace(` ${API_PREFIX}/`, " /"))
   .sort();

describe("x-audience: host and the build route list", () => {
   const marked = hostOperations(readSpec("api-doc.yaml"));

   it("puts outside the API only the health and metrics routes", () => {
      expect(
         buildRoutes.filter(
            (route) => !route.split(" ")[1].startsWith(`${API_PREFIX}/`),
         ),
      ).toEqual(OUTSIDE_API);
   });

   it("marks every API route a build process answers", () => {
      expect(apiBuildRoutes.filter((r) => !marked.includes(r))).toEqual([]);
   });

   it("names every marked operation a build process refuses", () => {
      expect(marked.filter((op) => !apiBuildRoutes.includes(op))).toEqual(
         [...HOST_NOT_BUILD].sort(),
      );
   });

   it.each(["api-doc.yaml", "api-doc.v1.yaml"])(
      "%s spells every audience `host`",
      (file) => {
         const values = audienceValues(readSpec(file));
         expect(values.length).toBeGreaterThan(0);
         expect(values.filter(([, value]) => value !== "host")).toEqual([]);
      },
   );

   it("marks the v1 host slice: status, environment push, publish, bind, load, entities and runs", () => {
      expect(hostOperations(readSpec("api-doc.v1.yaml"))).toEqual(
         [
            "GET /status",
            "POST /environments",
            "PATCH /environments/{}",
            "POST /environments/{}/packages",
            "POST /environments/{}/packages/{}/versions",
            "PATCH /environments/{}/packages/{}/versions/{}",
            "GET /environments/{}/packages/{}/versions/{}/status",
            "POST /environments/{}/packages/{}/versions/{}:load",
            "POST /environments/{}/packages/{}/versions/{}:unload",
            "GET /environments/{}/packages/{}/versions/{}/entities",
            "GET /environments/{}/packages/{}/versions/{}/build-plan",
            "GET /environments/{}/packages/{}/runs",
            "POST /environments/{}/packages/{}/runs",
            "GET /environments/{}/packages/{}/runs/{}",
            "PATCH /environments/{}/packages/{}/runs/{}",
         ].sort(),
      );
   });
});
