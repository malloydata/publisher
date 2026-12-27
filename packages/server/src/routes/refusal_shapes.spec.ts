// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The exact 400 bodies the routes answer for a malformed parameter, before any
 * controller runs, each `{ code, message }`.
 */

import { describe, expect, it, spyOn } from "bun:test";
import request from "supertest";
import { logger } from "../logger";
import { linesMentioning } from "../test_helpers/log_lines";
import { API_PREFIX, buildRouteApp } from "../test_helpers/route_app";

const app = buildRouteApp();
const ENV = `${API_PREFIX}/environments/env`;
const PKG = `${ENV}/packages/pkg`;
const PROJECT = `${API_PREFIX}/projects/env`;
const LEGACY_PKG = `${PROJECT}/packages/pkg`;

const invalidBoolean = (
   name: string,
   value: string,
   method: string,
   path: string,
) => ({
   code: 400,
   retry: "none",
   scope: "all",
   message:
      `Invalid ${name} value ${JSON.stringify(value)}: expected "true" or ` +
      `"false". Fix: ${method} ${path}?${name}=true.`,
});

const collectionReload = (route: string) => ({
   code: 400,
   retry: "none",
   scope: "all",
   message:
      "Reload recompiles one named resource, and this endpoint lists them. " +
      `Use GET ${route}?reload=true instead.`,
});

const reloadRemoved = {
   code: 400,
   retry: "none",
   scope: "all",
   message:
      "Environment reload was removed in 0.27.0. To pick up a package's " +
      "changed files, reload the package: GET /api/v0/environments/" +
      "{environmentName}/packages/{packageName}?reload=true. A changed " +
      "publisher.config.json is read when the server starts.",
};

describe("reload on one environment answers { code, message }, removed in 0.27.0", () => {
   it.each([
      [ENV, "true"],
      [ENV, "1"],
      // The legacy alias of the same route, refused the same way.
      [PROJECT, "true"],
      [PROJECT, "1"],
   ])("GET %s?reload=%s", async (path, value) => {
      const res = await request(app).get(`${path}?reload=${value}`);
      expect(res.status).toBe(400);
      expect(res.body).toEqual(reloadRemoved);
   });
});

describe("a malformed boolean query param answers { code, message }", () => {
   it.each([
      ["GET", PKG, "reload"],
      ["GET", `${PKG}/models`, "includeHiddenFilesAndSources"],
      ["GET", `${PKG}/models/m.malloy`, "includeHiddenFilesAndSources"],
      ["GET", `${PKG}/entities`, "includeHiddenFilesAndSources"],
      ["POST", `${ENV}/packages`, "dryRun"],
      ["GET", LEGACY_PKG, "reload"],
   ])("%s %s?%s=1", async (method, path, name) => {
      const res = await request(app)
         [method.toLowerCase() as "get"](`${path}?${name}=1`)
         .send({});
      expect(res.status).toBe(400);
      expect(res.body).toEqual(invalidBoolean(name, "1", method, path));
   });
});

describe("dropTables=true on a materialization delete answers { code, message }", () => {
   it.each([`${PKG}/materializations/m1`, `${LEGACY_PKG}/materializations/m1`])(
      "DELETE %s?dropTables=true",
      async (path) => {
         const res = await request(app).delete(`${path}?dropTables=true`);
         expect(res.status).toBe(400);
         expect(res.body).toEqual({
            code: 400,
            retry: "none",
            scope: "all",
            message:
               "dropTables=true is no longer supported: deleting a " +
               "materialization is record-only and never drops a table. " +
               "Delete without dropTables, and drop any table you want gone " +
               "yourself through its connection, after checking that no " +
               "remaining run, of any version, names a table with that name in " +
               "any place.",
         });
      },
   );
});

describe("dropTables=false answers that 0.27.0 removed it, with a fix that omits it", () => {
   it.each([`${PKG}/materializations/m1`, `${LEGACY_PKG}/materializations/m1`])(
      "DELETE %s?dropTables=false",
      async (path) => {
         const res = await request(app).delete(`${path}?dropTables=false`);
         expect(res.status).toBe(400);
         expect(res.body).toEqual({
            code: 400,
            message:
               `dropTables=false was removed in 0.27.0: a materialization ` +
               `delete is record-only and takes no dropTables. Fix: DELETE ` +
               `${path} (omit dropTables).`,
            retry: "none",
            scope: "all",
         });
      },
   );
});

describe("any other dropTables answers a fix that omits it", () => {
   it.each([
      [`${PKG}/materializations/m1`, "1"],
      [`${LEGACY_PKG}/materializations/m1`, "yes"],
   ])("DELETE %s?dropTables=%s", async (path, value) => {
      const res = await request(app).delete(`${path}?dropTables=${value}`);
      expect(res.status).toBe(400);
      expect(res.body).toEqual({
         code: 400,
         retry: "none",
         scope: "all",
         message:
            `Invalid dropTables value "${value}": a materialization delete ` +
            `is record-only and takes no dropTables. Fix: DELETE ${path} ` +
            `(omit dropTables).`,
      });
   });
});

describe("reload on a collection answers { code, message }", () => {
   it.each([
      [
         `${API_PREFIX}/environments`,
         `${API_PREFIX}/environments/{environmentName}/packages/{packageName}`,
      ],
      [`${ENV}/packages`, `${ENV}/packages/{packageName}`],
      [
         `${API_PREFIX}/projects`,
         `${API_PREFIX}/projects/{projectName}/packages/{packageName}`,
      ],
      [`${PROJECT}/packages`, `${PROJECT}/packages/{packageName}`],
   ])("GET %s?reload=true", async (path, route) => {
      const res = await request(app).get(`${path}?reload=true`);
      expect(res.status).toBe(400);
      expect(res.body).toEqual(collectionReload(route));
   });
});

it("givens that are not one JSON object answer { code, message }", async () => {
   const res = await request(app).get(
      `${PKG}/models/m.malloy?givens=${encodeURIComponent("[1]")}`,
   );
   expect(res.status).toBe(400);
   expect(res.body).toEqual({
      code: 400,
      retry: "none",
      scope: "all",
      message: "givens must be one JSON object",
   });
});

it("a workflow's bad skills value answers { code, message }", async () => {
   const res = await request(app).get(`${PKG}/workflows/a?skills=some`);
   expect(res.status).toBe(400);
   expect(res.body).toEqual({
      code: 400,
      retry: "none",
      scope: "all",
      message: `'skills' must be 'full' or 'summary', got "some".`,
   });
});

it("a skill set's bad skills value answers { code, message }", async () => {
   const res = await request(app).get(`${PKG}/skill-sets/s?skills=some`);
   expect(res.status).toBe(400);
   expect(res.body).toEqual({
      code: 400,
      retry: "none",
      scope: "all",
      message: `'skills' must be 'full' or 'summary', got "some".`,
   });
});

it("a repeated skills value is refused with the repeated values named", async () => {
   const res = await request(app).get(
      `${PKG}/workflows/a?skills=full&skills=summary`,
   );
   expect(res.status).toBe(400);
   expect(res.body).toEqual({
      code: 400,
      retry: "none",
      scope: "all",
      message: `'skills' must be 'full' or 'summary', got ["full","summary"].`,
   });
});

it("a workflow's skills are read through its sets, so the per-workflow skill routes are gone", async () => {
   for (const path of [
      `${PKG}/workflows/a/skills/s/SKILL.md`,
      `${PKG}/workflows/a/skills/s/SKILL.md?skillSet=x`,
   ]) {
      const res = await request(app).get(path);
      expect(res.status).toBe(404);
   }
});

it("a malformed skills value on a set or a workflow is logged as a refusal", async () => {
   const warn = spyOn(logger, "warn");
   try {
      await request(app).get(
         `${API_PREFIX}/environments/workflow-marker/packages/pkg/skill-sets/a?skills=some`,
      );
      await request(app).get(
         `${API_PREFIX}/environments/workflow-marker/packages/pkg/workflows/a?skills=some`,
      );
      expect(
         linesMentioning(warn, "workflow-marker").map(([message, fields]) => [
            message,
            (fields as { status: number }).status,
         ]),
      ).toEqual([
         ["Request refused", 400],
         ["Request refused", 400],
      ]);
   } finally {
      warn.mockRestore();
   }
});

it("a malformed param is logged once as a refusal", async () => {
   const warn = spyOn(logger, "warn");
   try {
      await request(app).get(
         `${API_PREFIX}/environments/refusal-marker?reload=1`,
      );
      expect(linesMentioning(warn, "refusal-marker")).toEqual([
         [
            "Request refused",
            expect.objectContaining({
               path: `${API_PREFIX}/environments/refusal-marker`,
               status: 400,
            }),
         ],
      ]);
   } finally {
      warn.mockRestore();
   }
});
