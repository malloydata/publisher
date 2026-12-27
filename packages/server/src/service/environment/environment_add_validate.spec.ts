// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";

import { BadRequestError } from "../../errors";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { Environment } from "./environment";
import { formatPublishRejections } from "../package/publish_checks";

/**
 * A package registered from a directory runs the publish checks before it is
 * served: a package they refuse is never resident and never announced to the
 * package-loaded hook (retrieval indexing).
 */
describe("Environment.addPackage runs the publish checks before serving", () => {
   let rootDir: string;
   let envPath: string;

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-addval-"));
      envPath = path.join(rootDir, "env");
      writePackageFiles(
         path.join(envPath, "pkg"),
         { "model.malloy": `source: ones is duckdb.sql("SELECT 1 as x")\n` },
         // An explores entry naming a file that does not exist is refused.
         { manifest: { name: "pkg", explores: ["missing.malloy"] } },
      );
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("a refused package is never served and never fires the loaded hook", async () => {
      const env = await Environment.create("e", envPath, []);
      const announced: string[] = [];
      env.setPackageLoadedHook((pkg) => announced.push(pkg.getPackageName()));

      const added = env.addPackage("pkg", {
         validate: (pkg) => formatPublishRejections(pkg),
      });
      await expect(added).rejects.toBeInstanceOf(BadRequestError);
      await expect(added).rejects.toThrow("missing.malloy");

      expect(announced).toEqual([]);
      expect(env.hasLoadedPackage("pkg")).toBe(false);
      expect(env.getPackageStatus("pkg")).toBeUndefined();
      expect(env.getFailedPackages().size).toBe(0);
   });

   it("a package the checks pass is served and announced", async () => {
      const env = await Environment.create("e", envPath, []);
      const announced: string[] = [];
      env.setPackageLoadedHook((pkg) => announced.push(pkg.getPackageName()));

      await env.addPackage("pkg", { validate: () => undefined });
      expect(announced).toEqual(["pkg"]);
      expect(env.hasLoadedPackage("pkg")).toBe(true);
   });
});
