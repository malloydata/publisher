// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, test } from "@playwright/test";
import { DEFAULT_ENV, PACKAGES, tmpName } from "./helpers/fixtures";
import { gotoHome, openEnvironment, openPackage } from "./helpers/navigation";
import { getPublisherStatus } from "./helpers/publisherStatus";

test.describe("packages — read", () => {
   test("environment page shows the packages heading", async ({ page }) => {
      await gotoHome(page);
      await openEnvironment(page, DEFAULT_ENV);
      await expect(
         page.getByRole("heading", { name: "Packages", level: 6 }),
      ).toBeVisible();
   });

   test("fixture packages are listed", async ({ page }) => {
      await gotoHome(page);
      await openEnvironment(page, DEFAULT_ENV);
      for (const pkg of [
         PACKAGES.storefront,
         PACKAGES.governed,
         PACKAGES.dataApp,
      ]) {
         // Scope to the package's row: the environment page also lists
         // materializations, whose Package column can render the same name as a
         // link, so a bare getByText(pkg) is ambiguous under strict mode.
         await expect(
            page
               .getByRole("region", { name: "Packages" })
               .getByRole("button", { name: pkg, exact: true }),
         ).toBeVisible();
      }
   });

   test("clicking a package tile routes to /:env/:package", async ({
      page,
   }) => {
      await gotoHome(page);
      await openEnvironment(page, DEFAULT_ENV);
      await openPackage(page, DEFAULT_ENV, PACKAGES.storefront);
   });
});

test.describe("packages — mutable CRUD", () => {
   test.beforeAll(async ({}, testInfo) => {
      const baseURL = testInfo.project.use.baseURL ?? "http://localhost:4000";
      const { mutable } = await getPublisherStatus(baseURL);
      test.skip(!mutable, "publisher is read-only");
   });

   // The lifecycle test deletes its environment as its last step, so a failure
   // anywhere before that (a slow or failed git clone, most often) would leave
   // it registered, and every later spec that reads the environment listing
   // sees an extra row. Delete it here whatever happened; a DELETE of an
   // environment the test already removed is harmless.
   let createdEnv: string | undefined;
   // Playwright needs the fixtures argument to pass testInfo second.
   // eslint-disable-next-line no-empty-pattern
   test.afterEach(async ({}, testInfo) => {
      if (!createdEnv) return;
      const env = createdEnv;
      createdEnv = undefined;
      const baseURL = testInfo.project.use.baseURL ?? "http://localhost:4000";
      const res = await fetch(
         `${baseURL}/api/v0/environments/${encodeURIComponent(env)}`,
         { method: "DELETE" },
      );
      expect(
         res.ok || res.status === 404,
         `cleanup DELETE of ${env}: ${res.status}`,
      ).toBe(true);
   });

   test("Add Package button is present on environment page", async ({
      page,
   }) => {
      await gotoHome(page);
      await openEnvironment(page, DEFAULT_ENV);
      await expect(
         page.getByRole("button", { name: "Add Package" }),
      ).toBeVisible();
   });

   test("package tile exposes Package actions menu", async ({ page }) => {
      await gotoHome(page);
      await openEnvironment(page, DEFAULT_ENV);
      const actions = page.getByRole("button", {
         name: `Package actions for ${PACKAGES.storefront}`,
      });
      await expect(actions).toBeVisible();
      await actions.click();
      await expect(page.getByRole("menu")).toBeVisible();
      await page.keyboard.press("Escape");
   });

   test("create env → add package from git → open → back → delete package → delete env", async ({
      page,
   }) => {
      test.setTimeout(180_000);

      const envName = tmpName("env");
      createdEnv = envName;
      const packageName = "ecommerce";
      const packageLocation =
         "https://github.com/credibledata/malloy-samples/tree/main/ecommerce";
      const packageDescription = `playwright fixture ${new Date().toISOString()}`;

      // --- 1. Create a disposable environment ---
      await gotoHome(page);
      await page.getByRole("button", { name: "Add environment" }).click();
      const createEnvDialog = page.getByRole("dialog", {
         name: "New environment",
      });
      await createEnvDialog.getByLabel("Name").fill(envName);
      await createEnvDialog
         .getByRole("button", { name: "Create environment" })
         .click();
      await expect(createEnvDialog).toBeHidden();
      await expect(
         page
            .getByRole("region", { name: "Environments" })
            .getByRole("button", { name: envName, exact: true }),
      ).toBeVisible();

      // --- 2. Open it ---
      // An environment row is the click target itself.
      await page
         .getByRole("region", { name: "Environments" })
         .getByRole("button", { name: envName, exact: true })
         .click();
      await expect(page).toHaveURL(new RegExp(`/${envName}/?$`));

      // Fresh env: no packages yet.
      await expect(
         page.getByRole("heading", { name: "Packages", level: 6 }),
      ).toBeVisible();

      // --- 3. Add ecommerce package from git ---
      await page.getByRole("button", { name: "Add Package" }).click();
      const addPkgDialog = page.getByRole("dialog", {
         name: "New package",
      });
      await expect(addPkgDialog).toBeVisible();
      await addPkgDialog.getByLabel("Name").fill(packageName);
      // Description uses a rich-text area; the `textarea[name=description]` is
      // the actual editable; fall back to filling via role so both renderings pass.
      await addPkgDialog
         .locator("textarea[name=description]")
         .fill(packageDescription);
      await addPkgDialog.getByLabel("Location").fill(packageLocation);
      await addPkgDialog
         .getByRole("button", { name: "Create package" })
         .click();

      // Git clone can take a while; wait up to 60s for the tile to appear.
      const pkgTile = page.getByText(packageName, { exact: true });
      await expect(pkgTile).toBeVisible({ timeout: 60_000 });
      // Dialog closes when the server responds; don't race it against the tile.
      await expect(addPkgDialog).toBeHidden({ timeout: 60_000 });

      // --- 4. Open the package ---
      await pkgTile.click();
      await expect(page).toHaveURL(new RegExp(`/${envName}/${packageName}/?$`));

      // --- 5. Go back to the environment ---
      await page.goBack();
      await expect(page).toHaveURL(new RegExp(`/${envName}/?$`));
      await expect(
         page.getByRole("heading", { name: "Packages", level: 6 }),
      ).toBeVisible();

      // --- 6. Delete the package ---
      await page
         .getByRole("button", { name: `Package actions for ${packageName}` })
         .dispatchEvent("click");
      await page.getByRole("menuitem", { name: "Delete" }).click();
      const deletePkgDialog = page.getByRole("dialog", {
         name: "Delete package",
      });
      await expect(deletePkgDialog).toContainText(packageName);
      await deletePkgDialog
         .getByRole("button", { name: "Delete package" })
         .click();
      await expect(deletePkgDialog).toBeHidden();
      await expect(page.getByText(packageName, { exact: true })).toHaveCount(0);

      // --- 7. Go back to Home and delete the environment ---
      await page.goto("/");
      await expect(
         page
            .getByRole("region", { name: "Environments" })
            .getByRole("button", { name: envName, exact: true }),
      ).toBeVisible();
      await page
         .getByRole("button", { name: `Environment actions for ${envName}` })
         .dispatchEvent("click");
      await page.getByRole("menuitem", { name: "Delete" }).click();
      const deleteEnvDialog = page.getByRole("dialog", {
         name: "Delete environment",
      });
      await expect(deleteEnvDialog).toContainText(envName);
      await deleteEnvDialog
         .getByRole("button", { name: "Delete environment" })
         .click();
      await expect(deleteEnvDialog).toBeHidden();
      await expect(
         page
            .getByRole("region", { name: "Environments" })
            .getByRole("button", { name: envName, exact: true }),
      ).toHaveCount(0);
   });
});

test.describe("packages — mutability parity with /api/v0/status", () => {
   test("Add Package renders iff the publisher reports mutable", async ({
      page,
   }, testInfo) => {
      const baseURL = testInfo.project.use.baseURL ?? "http://localhost:4000";
      const { mutable } = await getPublisherStatus(baseURL);
      const expected = mutable ? 1 : 0;

      await gotoHome(page);
      await openEnvironment(page, DEFAULT_ENV);
      await expect(
         page.getByRole("button", { name: "Add Package" }),
      ).toHaveCount(expected);
   });
});
