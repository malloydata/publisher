// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";

import { BadRequestError, ModelCompilationError } from "../../errors";
import { Environment } from "./environment";
import { writePackageFiles } from "../../test_helpers/temp_package";

/**
 * Regression tests for publish-validation ROLLBACK, guarding against the two
 * data-loss bugs a code review found:
 *
 *  1. No-location create rollback must NOT delete a pre-existing user
 *     directory. The controller now `unloadPackage`s (evict from memory, keep
 *     files) instead of `deletePackage` (which renames + rm's the tree).
 *
 *  2. A location update/reinstall that fails validation (here, an invalid
 *     persistence policy) must roll back to the PREVIOUS tree rather than
 *     swapping the rejected one in and 400-ing after.
 *     Validation now happens inside `installPackage`'s swap window.
 *
 * Both run against a real `Environment` + real `Package.create` over temp dirs.
 */
describe("publish-validation rollback (real Environment)", () => {
   let rootDir: string;
   let envPath: string;

   const GOOD_MODEL = `source: ones is duckdb.sql("SELECT 1 as x")\n`;
   const BAD_MODEL = `source: twos is duckdb.sql("SELECT 2 as y")\n`;

   async function writePackageDir(
      dir: string,
      manifest: Record<string, unknown>,
      model: string,
   ): Promise<void> {
      writePackageFiles(
         dir,
         {
            "model.malloy": model,
         },
         {
            manifest: {
               name: "pkg",
               description: "rollback fixture",
               ...manifest,
            },
         },
      );
   }

   async function copyDir(src: string, dst: string): Promise<void> {
      await fs.mkdir(dst, { recursive: true });
      await fs.cp(src, dst, { recursive: true });
   }

   beforeEach(async () => {
      rootDir = await fs.mkdtemp(path.join(os.tmpdir(), "publisher-rollback-"));
      envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
   });

   afterEach(async () => {
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   it("Fix 1: unloadPackage evicts from memory but keeps the on-disk directory", async () => {
      // Mimics the no-location create path: a pre-existing package directory is
      // registered, then rolled back. unloadPackage must not touch the files.
      const env = await Environment.create("testEnv", envPath, []);
      const pkgDir = path.join(envPath, "pkg");
      await writePackageDir(pkgDir, {}, GOOD_MODEL);

      await env.addPackage("pkg");
      expect(env.getPackageStatus("pkg")).toBeDefined();

      await env.unloadPackage("pkg");

      // Evicted from memory...
      expect(env.getPackageStatus("pkg")).toBeUndefined();
      // ...but the user's files are untouched.
      const modelText = await fs.readFile(
         path.join(pkgDir, "model.malloy"),
         "utf-8",
      );
      expect(modelText).toBe(GOOD_MODEL);
   });

   it("Fix 2: a reinstall whose tree fails to load restores the previous tree", async () => {
      const env = await Environment.create("testEnv", envPath, []);

      const goodFixture = path.join(rootDir, "good");
      const badFixture = path.join(rootDir, "bad");
      await writePackageDir(goodFixture, {}, GOOD_MODEL);
      // A model that does not compile fails the load.
      await writePackageDir(badFixture, {}, "source: nope is \n");

      // First install: the good tree is served.
      await env.installPackage("pkg", (stagingPath) =>
         copyDir(goodFixture, stagingPath),
      );
      expect(await env.getModelFileText("pkg", "model.malloy")).toBe(
         GOOD_MODEL,
      );

      // Reinstall with a tree that fails to load, inside the swap.
      await expect(
         env.installPackage("pkg", (stagingPath) =>
            copyDir(badFixture, stagingPath),
         ),
      ).rejects.toBeInstanceOf(ModelCompilationError);

      // The previous (good) tree is still the one on disk — the rejected tree
      // was rolled back, not swapped in.
      expect(await env.getModelFileText("pkg", "model.malloy")).toBe(
         GOOD_MODEL,
      );
   });

   it("a valid location reinstall still succeeds (no false rollback)", async () => {
      const env = await Environment.create("testEnv", envPath, []);
      const goodFixture = path.join(rootDir, "good");
      const nextFixture = path.join(rootDir, "next");
      await writePackageDir(goodFixture, {}, GOOD_MODEL);
      await writePackageDir(
         nextFixture,
         { materialization: { scope: "version", schedule: "0 * * * *" } },
         BAD_MODEL,
      );

      await env.installPackage("pkg", (stagingPath) =>
         copyDir(goodFixture, stagingPath),
      );
      await env.installPackage("pkg", (stagingPath) =>
         copyDir(nextFixture, stagingPath),
      );
      expect(await env.getModelFileText("pkg", "model.malloy")).toBe(BAD_MODEL);
   });

   // DEPRECATED FEATURE COVERAGE — delete together with
   // `explores` (see RELEASE_NOTES deprecations).
   describe("deprecated: explores", () => {
      it("updatePackage normalizes a ./-prefixed body explores (no false 400, persists normalized)", async () => {
         // API-body explores must go through the same normalization the worker
         // applies to on-disk explores, so `./model.malloy` validates and persists
         // as `model.malloy` rather than being rejected with a misleading 404.
         const env = await Environment.create("testEnv", envPath, []);
         const pkgDir = path.join(envPath, "pkg");
         await writePackageDir(pkgDir, {}, GOOD_MODEL);
         await env.addPackage("pkg");

         const updated = await env.updatePackage("pkg", {
            name: "pkg",
            explores: ["./model.malloy"],
         });

         // Accepted (no BadRequestError) and stored in normalized form...
         expect(updated.explores).toEqual(["model.malloy"]);
         // ...both in memory and on disk.
         const manifest = JSON.parse(
            await fs.readFile(path.join(pkgDir, "publisher.json"), "utf-8"),
         );
         expect(manifest.explores).toEqual(["model.malloy"]);
      });
   });

   // DEPRECATED FEATURE COVERAGE — delete together with
   // `.malloynb` notebooks (see RELEASE_NOTES deprecations).
   describe("deprecated: .malloynb notebooks", () => {
      it("compileSource checks a notebook path at append, refuses it at file, and a model path still compiles", async () => {
         // At append, /compile checks the text against the notebook's Malloy
         // cells, as /query runs it. At file scope a notebook is not Malloy
         // text, so it is refused up front rather than left to a confusing
         // downstream parse error.
         const env = await Environment.create("testEnv", envPath, []);
         const pkgDir = path.join(envPath, "pkg");
         await writePackageDir(pkgDir, {}, GOOD_MODEL);
         await fs.writeFile(
            path.join(pkgDir, "report.malloynb"),
            `>>>markdown\n# Report\n`,
         );
         await env.addPackage("pkg");

         // This notebook has no code cells, so `ones` is not defined there.
         const appended = await env.compileSource(
            "pkg",
            "report.malloynb",
            "run: ones",
         );
         expect(
            appended.problems.some(
               (p) => p.severity === "error" && p.message.includes("ones"),
            ),
         ).toBe(true);
         await expect(
            env.compileSource(
               "pkg",
               "report.malloynb",
               "run: ones",
               false,
               undefined,
               "file",
            ),
         ).rejects.toBeInstanceOf(BadRequestError);

         // The .malloy model still compiles ad-hoc source (no regression).
         const { problems } = await env.compileSource(
            "pkg",
            "model.malloy",
            "run: ones -> { select: x }",
         );
         expect(problems.some((p) => p.severity === "error")).toBe(false);
      });
   });
});
