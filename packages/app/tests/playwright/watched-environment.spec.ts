// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, test } from "@playwright/test";
import {
   exampleFixture,
   registerPackageEnv,
   type PackageEnv,
} from "./helpers/packageEnv";

/**
 * The Console asks whether a package's environment is the watched one from
 * `watchedEnvironment` on `GET /api/v0/status`, never from the v0
 * `/watch-mode/status` route 0.27.0 removed: the Package and Model pages
 * would otherwise 404 on every visit and read every package as unwatched.
 * (The server watches only an environment configured at boot, so the
 * authoring environment registered here is not the watched one; what is
 * checked is where the Console asks.)
 */

let pe: PackageEnv;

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

   for (const page of [
      { name: "package page", path: () => `/${pe.path}` },
      {
         name: "model page",
         path: () => `/${pe.path}/storefront.malloy`,
      },
   ]) {
      test(`the ${page.name} reads it from /status`, async ({
         page: browser,
      }) => {
         const paths: string[] = [];
         browser.on("request", (request) => {
            if (["fetch", "xhr"].includes(request.resourceType()))
               paths.push(new URL(request.url()).pathname);
         });
         await browser.goto(page.path());
         await browser.waitForLoadState("networkidle");
         expect(paths).toContain("/api/v0/status");
         expect(paths.filter((p) => p.includes("/watch-mode"))).toEqual([]);
      });
   }
});
