// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `includeHiddenFilesAndSources=true` on the REST routes that take it is
 * accepted only with `rest.includeHiddenFilesAndSources` on. Off (the
 * default), it answers 400 naming the setting before any controller runs,
 * rather than dropping the flag and answering from the surface; `false` and no
 * value pass either way. On, the controller receives it. The legacy
 * `/projects` routes never read the flag.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import request from "supertest";
import { installSettings } from "../test_helpers/settings_env";
import { API_PREFIX, buildRouteApp } from "../test_helpers/route_app";

const PKG = `${API_PREFIX}/environments/env/packages/pkg`;
const ALLOW = "PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES";

/** What each route's controller was called with, in call order. */
function recordingApp() {
   const hidden: unknown[] = [];
   const app = buildRouteApp({
      modelController: {
         listModels: async (
            _e: string,
            _p: string,
            options?: { includeHiddenFilesAndSources?: boolean },
         ) => {
            hidden.push(options?.includeHiddenFilesAndSources);
            return [];
         },
         getModel: async (
            _e: string,
            _p: string,
            _m: string,
            options?: { includeHiddenFilesAndSources?: boolean },
         ) => {
            hidden.push(options?.includeHiddenFilesAndSources);
            return {} as never;
         },
      },
      packageController: {
         getPackageEntities: async (
            _e: string,
            _p: string,
            _v: unknown,
            includeHidden?: boolean,
         ) => {
            hidden.push(includeHidden);
            return {} as never;
         },
      },
      queryController: {
         getQuery: async (args: { includeHiddenFilesAndSources?: boolean }) => {
            hidden.push(args.includeHiddenFilesAndSources);
            return {} as never;
         },
         recordRefusal: async () => undefined,
      },
   } as never);
   return { app, hidden };
}

const ROUTES: [method: "get" | "post", path: string][] = [
   ["get", `${PKG}/models`],
   ["get", `${PKG}/models/m.malloy`],
   ["get", `${PKG}/entities`],
   ["post", `${PKG}/models/m.malloy/query`],
];

const refusal = (method: string, path: string) => ({
   code: 400,
   retry: "none",
   scope: "all",
   message:
      `includeHiddenFilesAndSources=true is refused on ${method} ${path}: ` +
      `this server does not accept it. It shows what a package's ` +
      `index.malloy hides, so it is off unless the server runs with ` +
      `rest.includeHiddenFilesAndSources ` +
      `(PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES=true). ` +
      `Omit the parameter to read the package's published surface.`,
});

describe("includeHiddenFilesAndSources with the setting off (the default)", () => {
   let restore: () => void;
   beforeEach(() => {
      restore = installSettings().restore;
   });
   afterEach(() => restore());

   it.each(ROUTES)(
      "%s %s?…=true answers 400 naming the setting",
      async (method, path) => {
         const { app, hidden } = recordingApp();
         const res = await request(app)
            [method](`${path}?includeHiddenFilesAndSources=true`)
            .send({ query: "run: s -> v" });
         expect(res.status).toBe(400);
         expect(res.body).toEqual(refusal(method.toUpperCase(), path));
         expect(hidden).toEqual([]);
      },
   );

   it.each(ROUTES)("%s %s passes false and no value", async (method, path) => {
      const { app, hidden } = recordingApp();
      for (const query of ["", "?includeHiddenFilesAndSources=false"]) {
         const res = await request(app)
            [method](`${path}${query}`)
            .send({ query: "run: s -> v" });
         expect(res.status).toBe(200);
      }
      expect(hidden).toEqual([false, false]);
   });
});

describe("includeHiddenFilesAndSources with rest.includeHiddenFilesAndSources on", () => {
   let restore: () => void;
   beforeEach(() => {
      restore = installSettings({ env: { [ALLOW]: "true" } }).restore;
   });
   afterEach(() => restore());

   it.each(ROUTES)(
      "%s %s hands true to the controller",
      async (method, path) => {
         const { app, hidden } = recordingApp();
         const res = await request(app)
            [method](`${path}?includeHiddenFilesAndSources=true`)
            .send({ query: "run: s -> v" });
         expect(res.status).toBe(200);
         expect(hidden).toEqual([true]);
      },
   );
});
