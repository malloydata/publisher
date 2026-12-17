// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, test, type Page } from "@playwright/test";
import {
   exampleFixture,
   registerPackageEnv,
   type PackageEnv,
} from "./helpers/packageEnv";

/**
 * The Console learns whether a package's environment is the watched one from
 * `watchedEnvironment` on `GET /api/v0/status`, never from the v0
 * `/watch-mode/status` route 0.27.0 removed.
 *
 * Only the unwatched case can run here. The server watches an environment
 * named in its config file on disk (at boot, or through the admin API's
 * `PUT /watch-mode`), and the authoring environments are registered over
 * REST after boot, so none of them is ever the watched one.
 */

let pe: PackageEnv;

/** Every fetch/xhr the page makes while `run` does. */
async function requestsDuring(page: Page, run: () => Promise<void>) {
   const seen: URL[] = [];
   page.on("request", (request) => {
      if (["fetch", "xhr"].includes(request.resourceType()))
         seen.push(new URL(request.url()));
   });
   await run();
   await page.waitForLoadState("networkidle");
   return seen;
}

const askedRemovedRoute = (seen: URL[]) =>
   seen.filter((url) => url.pathname.includes("/watch-mode"));

test.describe("the watched environment", () => {
   // eslint-disable-next-line no-empty-pattern
   test.beforeAll(async ({}, testInfo) => {
      pe = await registerPackageEnv(
         testInfo.project.use.baseURL ?? "http://localhost:4000",
         "watched",
         exampleFixture("storefront"),
         "storefront",
      );
   });
   test.afterAll(async () => {
      await pe?.dispose();
   });

   test("an unwatched package's page lists only what it publishes", async ({
      page,
   }) => {
      const seen = await requestsDuring(page, async () => {
         await page.goto(`/${pe.path}`);
      });
      const listings = seen.filter((url) =>
         url.pathname.endsWith(`/packages/${pe.pkg}/models`),
      );
      expect(listings.length).toBeGreaterThan(0);
      for (const url of listings)
         expect(
            url.searchParams.get("includeHiddenFilesAndSources"),
         ).toBeNull();
      expect(askedRemovedRoute(seen)).toEqual([]);
   });

   test("the model page never asks the removed route", async ({ page }) => {
      const seen = await requestsDuring(page, async () => {
         await page.goto(`/${pe.path}/storefront.malloy`);
      });
      expect(askedRemovedRoute(seen)).toEqual([]);
   });
});
