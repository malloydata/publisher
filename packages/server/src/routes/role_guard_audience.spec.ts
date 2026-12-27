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
 * compares; a v1 custom method (`{versionId}:unload`) keeps its verb.
 */
const shape = (path: string) => path.replace(/\{\w+\}|(?<=\/):\w+/g, "{}");

type Spec = { paths: Record<string, Record<string, Record<string, unknown>>> };

function readSpec(file: string): Spec {
   return parse(readFileSync(resolve(REPO_ROOT, file), "utf8")) as Spec;
}

type Audience = "host" | "both";

/** An `x-audience` value read as one of the two marks, or null for any other spelling. */
function audienceOf(value: unknown): Audience | null {
   if (value === "host") return "host";
   if (
      Array.isArray(value) &&
      value.length === 2 &&
      value[0] === "host" &&
      value[1] === "public"
   ) {
      return "both";
   }
   return null;
}

/** `METHOD /shape` of every operation the spec marks with `audience`, or either mark when omitted. */
function hostOperations(spec: Spec, audience?: Audience): string[] {
   const marked: string[] = [];
   for (const [path, item] of Object.entries(spec.paths)) {
      for (const verb of VERBS) {
         const value = item[verb]?.["x-audience"];
         if (value === undefined) continue;
         const mark = audienceOf(value);
         if (mark && (audience === undefined || mark === audience)) {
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
 * Operations a host calls that a build process refuses: a serving worker's,
 * never a runner's. Remove an entry when BUILD_ROUTES gains it.
 */
const HOST_NOT_BUILD = [
   // Unloading an environment, or one version, from a worker.
   "DELETE /environments/{}",
   "DELETE /environments/{}/packages/{}/versions/{}",
   // The binding record a host pushes to a serving copy, and reads back.
   "GET /environments/{}/packages/{}/versions/{}/inputs",
   "PUT /environments/{}/packages/{}/versions/{}/inputs",
   // The input contract a host reads and keeps.
   "GET /environments/{}/packages/{}/versions/{}/contract",
   // The per-package confirmation of a version missing from /status.
   "GET /environments/{}/packages/{}/status",
   // The entities a control plane reads from a serving copy at publish.
   "GET /environments/{}/packages/{}/entities",
   // Host and public. Whether a build process answers GET package (the
   // planner's read before a build) is an open decision.
   "GET /environments/{}/packages/{}",
   "POST /connections/test",
   "GET /environments/{}/connections/{}",
   "GET /environments/{}/connections/{}/schemas",
   "GET /environments/{}/connections/{}/schemas/{}/tables",
   "POST /environments/{}/connections/{}/sqlQuery",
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

   it("marks every API route a build process answers host-only", () => {
      const hostOnly = hostOperations(readSpec("api-doc.yaml"), "host");
      expect(apiBuildRoutes.filter((r) => !hostOnly.includes(r))).toEqual([]);
   });

   it("names every marked operation a build process refuses", () => {
      expect(marked.filter((op) => !apiBuildRoutes.includes(op))).toEqual(
         [...HOST_NOT_BUILD].sort(),
      );
   });

   it.each(["api-doc.yaml", "api-doc.v1.yaml"])(
      "%s spells every audience `host` or `[host, public]`",
      (file) => {
         const values = audienceValues(readSpec(file));
         expect(values.length).toBeGreaterThan(0);
         expect(values.filter(([, value]) => !audienceOf(value))).toEqual([]);
      },
   );

   it("marks the v1 host slice host-only", () => {
      expect(hostOperations(readSpec("api-doc.v1.yaml"), "host")).toEqual(
         [
            "GET /status",
            "POST /environments",
            "PATCH /environments/{}",
            "DELETE /environments/{}",
            "POST /environments/{}/packages",
            "POST /environments/{}/packages/{}/versions",
            "PATCH /environments/{}/packages/{}/versions/{}",
            "DELETE /environments/{}/packages/{}/versions/{}",
            "GET /environments/{}/packages/{}/versions/{}/status",
            "POST /environments/{}/packages/{}/versions/{}:unload",
            "GET /environments/{}/packages/{}/versions/{}/entities",
            "GET /environments/{}/packages/{}/versions/{}/contract",
            "GET /environments/{}/packages/{}/versions/{}/build-plan",
            "GET /environments/{}/packages/{}/runs",
            "POST /environments/{}/packages/{}/runs",
            "GET /environments/{}/packages/{}/runs/{}",
            "PATCH /environments/{}/packages/{}/runs/{}",
            "GET /environments/{}/packages/{}/runs/{}/manifest",
         ].sort(),
      );
   });

   it("marks the v1 operations a host shares with the public", () => {
      expect(hostOperations(readSpec("api-doc.v1.yaml"), "both")).toEqual(
         [
            "GET /environments/{}/packages/{}",
            "PUT /environments/{}/packages/{}/versions/{}",
            "GET /environments/{}/connections/{}",
            "GET /environments/{}/connections/{}/schemas",
            "GET /environments/{}/connections/{}/schemas/{}/tables",
            "POST /environments/{}/connections/{}:run-sql",
         ].sort(),
      );
   });
});
