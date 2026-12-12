// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which failed project-wide reads count as BigQuery refusing the caller,
 * and for which project. Only a permission reason (`accessDenied`) is a
 * refusal a rebuild reads again until a grant; a bare 403 or "Access
 * Denied" reads as one (each dataset is read instead) without settling
 * anything; a 403 for a rate limit, a quota or a backend error is no
 * refusal at all. Each is tracked for its own project.
 */

import { describe, expect, it } from "bun:test";
import { BigQueryCatalog } from "./bigquery";
import type { CatalogIO } from "./catalog_io";

/** A catalog whose region read of each project in `failures` throws it. */
function catalogFailing(failures: Record<string, unknown>): BigQueryCatalog {
   const io: CatalogIO = {
      dialectName: "standardsql",
      rows: async () => [],
      completeRows: async (sql: string) => {
         const project = /FROM `([^`]+)`\.`region-/.exec(sql)?.[1] ?? "";
         if (project in failures) throw failures[project];
         return [];
      },
      datasetLocations: async () => ["us"],
      jobContext: () => ({ projects: ["a"], location: "us" }),
   };
   return new BigQueryCatalog(new Map(), io, "bq");
}

const err = (message: string, extra: Record<string, unknown> = {}) =>
   Object.assign(new Error(message), extra);

describe("a refused project-wide BigQuery read", () => {
   it("settles only a permission reason, for its own project", async () => {
      const catalog = catalogFailing({
         a: err("Exceeded rate limits", {
            code: 403,
            errors: [{ reason: "rateLimitExceeded" }],
         }),
         b: err("Access Denied", {
            code: 403,
            errors: [{ reason: "accessDenied" }],
         }),
      });
      expect(await catalog.collatedDatasets("a")).toBeUndefined();
      expect(await catalog.collatedDatasets("b")).toBeUndefined();
      // b's refusal neither settles a's rate limit nor makes it one.
      expect(catalog.projectReadRefused("b")).toBe(true);
      expect(catalog.projectReadRefused("a")).toBe(false);
      expect(catalog.projectReadDenied).toBe(true);
   });

   it("reads a 403 for a passing failure as no refusal, and a bare one as a likely one that settles nothing", async () => {
      for (const reason of [
         "rateLimitExceeded",
         "quotaExceeded",
         "backendError",
         "internalError",
      ]) {
         const catalog = catalogFailing({
            a: err("forbidden for now", { code: 403, errors: [{ reason }] }),
         });
         await catalog.collatedDatasets("a");
         expect([
            catalog.projectReadDenied,
            catalog.projectReadRefused("a"),
         ]).toEqual([false, false]);
      }
      for (const failure of [
         err("Access Denied"),
         err("forbidden", { code: 403 }),
         err("User does not have bigquery.tables.list permission"),
      ]) {
         const catalog = catalogFailing({ a: failure });
         await catalog.collatedDatasets("a");
         expect([
            catalog.projectReadDenied,
            catalog.projectReadRefused("a"),
         ]).toEqual([true, false]);
      }
      const timedOut = catalogFailing({ a: err("Query timed out") });
      await timedOut.collatedDatasets("a");
      expect(timedOut.projectReadDenied).toBe(false);
   });

   it("keeps a project's permission refusal when a later read of it reads only as likely", async () => {
      const catalog = catalogFailing({
         a: err("Access Denied", { errors: [{ reason: "accessDenied" }] }),
      });
      await catalog.collatedDatasets("a");
      await catalog.tableTypes([
         { projects: ["a"], dataset: "a.ds", datasetName: "ds", name: "t" },
      ] as never);
      expect(catalog.projectReadRefused("a")).toBe(true);
      expect(catalog.tableTypesFailedOn).toBe("a");
   });
});
